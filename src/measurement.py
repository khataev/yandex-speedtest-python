import time
from concurrent.futures import ThreadPoolExecutor
from statistics import mean, stdev
from typing import NamedTuple

from config_client import YandexConfig
from consts import MB
from errors import NoSuitableSession, SSEConnectionEstablishError
from interfaces import UI, MeasurementSession
from sessions import (
    DownloadSession,
    LatencySession,
    SimpleSession,
    SSESession,
    WebsocketSession,
)

__all__ = ["MeasureDownload", "MeasureUpload"]


class MeasureLatency:
    @staticmethod
    def run(config: YandexConfig, ui: UI) -> None:
        probes = [probe for probe in config["latency"]["probes"] if probe["url"]]
        best_latency: float | None = None
        mean_latency: float | None = None
        jitter: float | None = None
        if probes:
            probe = probes[0]

            session = LatencySession(probe, ui)
            try:
                session.start()
                latencies = [
                    latency
                    for _ in range(10)
                    if (latency := session.make_request()) is not None
                ]
                if latencies:
                    best_latency = min(latencies)
                    mean_latency = mean(latencies)
                    jitter = stdev(latencies) if len(latencies) > 1 else 0.0
            finally:
                session.stop()
        ui.print_latency_info(best_latency, mean_latency, jitter)


class MeasureDownload:
    @classmethod
    def run(cls, config: YandexConfig, ui: UI) -> None:
        session = cls.prepare_session(config, ui)
        final_frame = run_measurement(session, ui)
        if final_frame is not None:
            ui.set_debug_context(
                "⬅️  Получено", f"{final_frame.bytes_read / MB:0.2f} МБ"
            )
            ui.render_download_totals(final_frame.speed)

    @staticmethod
    def prepare_session(config: YandexConfig, ui: UI) -> MeasurementSession:
        probes = DownloadSession.select_probes(config)

        if probes:
            return DownloadSession.prepare(probes[0], ui)
        else:
            raise NoSuitableSession()


class MeasureUpload:
    @classmethod
    def run(cls, config: YandexConfig, ui: UI) -> None:
        session = cls.prepare_session(config, ui)
        ui.set_is_download(False)
        final_frame = run_measurement(session, ui)
        if final_frame is not None:
            ui.set_debug_context(
                "➡️  Отправлено", f"{final_frame.bytes_read / MB:0.2f} МБ"
            )
            ui.render_upload_totals(final_frame.speed)

    @staticmethod
    def prepare_session(config: YandexConfig, ui: UI) -> MeasurementSession:
        # Стратегия по-умолчанию: WS -> SSE -> Simple POST
        probes = WebsocketSession.select_probes(config)

        if probes:
            return WebsocketSession.prepare(probes[0], ui)

        probes = SSESession.select_probes(config)
        if probes:
            try:
                return SSESession.prepare(probes[0], ui)
            except SSEConnectionEstablishError:
                pass

        probes = SimpleSession.select_probes(config)

        if probes:
            return SimpleSession.prepare(probes[0], ui)
        else:
            raise NoSuitableSession()


class FinalFrame(NamedTuple):
    bytes_read: int
    speed: float


def calculate_bits_per_second(byte_count: int, duration_s: float) -> float:
    return (byte_count * 8) / (duration_s)


def run_measurement(session: MeasurementSession, ui: UI) -> FinalFrame | None:
    final_frame: FinalFrame | None = None

    session.print_probe_info()

    try:
        with ThreadPoolExecutor(max_workers=100) as pool:
            try:
                session.start(pool)
                workers = [session.spawn_worker(pool)]

                NEW_WORKER_MARGIN = 1.05
                UI_UPDATE_INTERVAL_S = 0.1
                SPEED_EVAL_INTERVAL_S = 1.2
                SESSION_TICK_INTERVAL_S = 0.25
                start_at = time.perf_counter()
                next_ui_at, next_session_tick_at = (
                    start_at + UI_UPDATE_INTERVAL_S,
                    start_at + SESSION_TICK_INTERVAL_S,
                )
                next_sample_at: float | None = None
                prev_bytes_read: int | None = None
                prev_measure_at: float | None = None
                prev_instant_speed = 0.0
                keep_spawn_workers = True

                while workers:
                    ui.set_debug_context(
                        f"👷 Число потоков ({session.name()})", len(workers)
                    )

                    for worker in tuple(workers):
                        if worker.done():
                            worker.result()
                            workers.remove(worker)

                    if not workers:
                        break

                    next_update_at = min(next_ui_at, next_session_tick_at)
                    if keep_spawn_workers and next_sample_at:
                        next_update_at = min(next_update_at, next_sample_at)

                    time.sleep(max(0.0, next_update_at - time.perf_counter()))
                    snap = session.snapshot()
                    now, first_byte_at, bytes_read, progress = (
                        snap.now,
                        snap.first_byte_at,
                        snap.bytes_read,
                        snap.progress,
                    )

                    # Check session health before processing snapshot(if needed by its logic)
                    session.check_health()

                    if progress == 100:
                        assert first_byte_at is not None, (
                            "Замер не может завершиться до получения данных"
                        )

                        final_frame = FinalFrame(
                            bytes_read=bytes_read,
                            speed=calculate_bits_per_second(
                                bytes_read, now - first_byte_at
                            ),
                        )
                        break

                    if now >= next_ui_at:
                        if first_byte_at:
                            avg_speed = calculate_bits_per_second(
                                bytes_read, now - first_byte_at
                            )
                            ui.report_progress(
                                progress,
                                avg_speed,
                            )
                        next_ui_at = now + UI_UPDATE_INTERVAL_S

                    if next_sample_at is None:
                        if first_byte_at is not None:
                            next_sample_at = now + SPEED_EVAL_INTERVAL_S
                            prev_bytes_read = bytes_read
                            prev_measure_at = now
                    else:
                        if prev_bytes_read is None or prev_measure_at is None:
                            continue

                        if now >= next_sample_at:
                            next_sample_at = now + SPEED_EVAL_INTERVAL_S
                            # Skip if no new bytes sent
                            if bytes_read == prev_bytes_read:
                                continue

                            instant_speed = calculate_bits_per_second(
                                bytes_read - prev_bytes_read, now - prev_measure_at
                            )

                            if (
                                keep_spawn_workers
                                and instant_speed
                                > NEW_WORKER_MARGIN * prev_instant_speed
                            ):
                                workers.append(session.spawn_worker(pool))
                            else:
                                keep_spawn_workers = False

                            prev_bytes_read, prev_measure_at, prev_instant_speed = (
                                bytes_read,
                                now,
                                instant_speed,
                            )

                    if now >= next_session_tick_at:
                        session.tick()
                        next_session_tick_at = now + SESSION_TICK_INTERVAL_S

            finally:
                if final_frame is not None:
                    ui.report_progress(100, final_frame.speed, force=True)

                # gracefully stop workers
                session.stop()

            for worker in workers:
                worker.result()
    finally:
        # cleanup resources
        session.cleanup()

    return final_frame
