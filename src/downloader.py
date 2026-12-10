import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from urllib.parse import urlsplit

from config_client import DownloadProbe, YandexConfig
from connection_utils import ConnectionUtils
from consts import CHUNK_SIZE
from errors import ServerResponseError
from formulas import calculate_bits_per_second
from interfaces import UI
from primitives import FinalFrame, ProgressCounter


class Downloader:
    """Download manager"""

    # TODO: use requests lib?
    def __init__(self, url: str, counter: ProgressCounter, ui: UI):
        self._parsed_url = urlsplit(url)
        self._counter = counter
        self._ui = ui

    @staticmethod
    def select_probes(config: YandexConfig) -> list[DownloadProbe]:
        probes = [probe for probe in config["download"]["probes"] if probe["url"]]
        preferred = [
            probe for probe in probes if urlsplit(probe["url"]).path.endswith("/50mb")
        ]
        return preferred or [
            probe for probe in probes if "timeout" not in urlsplit(probe["url"]).query
        ]

    @classmethod
    def run(cls, config: YandexConfig, ui: UI) -> None:
        probes = cls.select_probes(config)
        if not probes:
            raise ValueError("Сервер для скачивания данных не найден")

        counter = ProgressCounter()
        downloader = cls(probes[0]["url"], counter, ui)

        stop = Event()
        final_frame: FinalFrame | None = None

        # TODO: how to calculate capacity?
        with ThreadPoolExecutor(max_workers=100) as pool:
            try:
                workers = [pool.submit(downloader.download, stop)]

                NEW_WORKER_MARGIN = 1.05
                UI_UPDATE_INTERVAL_S = 0.1
                SPEED_EVAL_INTERVAL_S = 1.2
                CONTROLLER_TICK_INTERVAL_S = 0.25
                start_at = time.perf_counter()
                next_ui_at, next_controller_tick_at = (
                    start_at + UI_UPDATE_INTERVAL_S,
                    start_at + CONTROLLER_TICK_INTERVAL_S,
                )
                next_sample_at: float | None = None
                prev_bytes_read: int | None = None
                prev_measure_at: float | None = None
                prev_instant_speed = 0.0
                keep_spawn_workers = True

                while workers:
                    ui.set_debug_context("Workers", len(workers))

                    for worker in tuple(workers):
                        if worker.done():
                            worker.result()
                            workers.remove(worker)

                    if not workers:
                        break

                    next_update_at = min(next_ui_at, next_controller_tick_at)
                    if keep_spawn_workers and next_sample_at:
                        next_update_at = min(next_update_at, next_sample_at)

                    time.sleep(max(0.0, next_update_at - time.perf_counter()))
                    snap = counter.snapshot()
                    now, first_byte_at, bytes_read, progress = (
                        snap.now,
                        snap.first_byte_at,
                        snap.bytes_read,
                        snap.progress,
                    )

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
                        stop.set()
                        break

                    if now >= next_ui_at:
                        if first_byte_at:
                            avg_speed = calculate_bits_per_second(
                                bytes_read, now - first_byte_at
                            )
                            ui.report_progress(
                                progress,
                                bytes_read,
                                avg_speed,
                                sum(worker.running() for worker in workers),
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
                                workers.append(
                                    pool.submit(downloader.download, stop)
                                )
                            else:
                                keep_spawn_workers = False

                            prev_bytes_read, prev_measure_at, prev_instant_speed = (
                                bytes_read,
                                now,
                                instant_speed,
                            )

                    if now >= next_controller_tick_at:
                        # controller.tick()
                        next_controller_tick_at = now + CONTROLLER_TICK_INTERVAL_S

            finally:
                stop.set()

            for worker in workers:
                worker.result()

        if final_frame is not None:
            ui.report_progress(
                100, final_frame.bytes_read, final_frame.speed, 0, force=True
            )

    def download(self, stop: Event) -> None:
        connection = ConnectionUtils.create_connection(self._parsed_url)
        target = ConnectionUtils.target_url(self._parsed_url)

        while not stop.is_set():
            try:
                connection.request("GET", target)
                with connection.getresponse() as response:
                    if response.status != 200:
                        raise ServerResponseError(
                            f"HTTP {response.status} {response.reason}, ожидался 200 ОК"
                        )

                    raw_length = response.getheader("Content-Length")

                    if raw_length is None:
                        raise ServerResponseError("Сервер не прислал Content-Length")

                    content_length = int(raw_length)
                    if content_length == 0:
                        raise ServerResponseError("Сервер вернул пустое тело ответа")

                    bytes_read = 0
                    while not stop.is_set() and (chunk := response.read(CHUNK_SIZE)):
                        bytes_read += len(chunk)
                        self._counter.increment_bytes(len(chunk))
            finally:
                connection.close()

            # TODO: нужно ли нам обрабатывать этот случай? При обрыве соединения ожидаю исключение от самой библиотеки?
            if bytes_read == 0 and not stop.is_set():
                raise ServerResponseError("Пустое тело ответа")
