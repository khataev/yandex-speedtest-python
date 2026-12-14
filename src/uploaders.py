import json
import os
import time
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from http.client import HTTPException, HTTPResponse, HTTPSConnection
from socket import SHUT_RDWR, socket
from threading import Event, Lock
from typing import Literal, NamedTuple
from urllib.parse import urlsplit
from uuid import uuid4

from config_client import UploadProbe, YandexConfig
from connection_utils import ConnectionUtils
from consts import CHUNK_SIZE
from errors import ServerResponseError
from formulas import calculate_bits_per_second
from interfaces import UI, MeasurementSession
from primitives import CounterSnapshot, FinalFrame, ProgressCounter


class MultipartParams(NamedTuple):
    boundary: str
    payload: bytes
    prefix: bytes
    suffix: bytes

    def body(self) -> bytes:
        return self.prefix + self.payload + self.suffix

    def iter_chunks(self, chunk_size: int) -> Iterator[bytes | memoryview]:
        yield self.prefix
        data = memoryview(self.payload)
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]
        yield self.suffix


class Uploader:
    @staticmethod
    def run(config: YandexConfig, ui: UI) -> None:
        session = Uploader.prepare_session(config, ui)
        Uploader.run_measurement(session, ui)

    @staticmethod
    def run_measurement(session: MeasurementSession, ui: UI) -> None:
        # counter = ProgressCounter()

        # sse_probes = SSEUploader.select_probes(config)
        # sse_uploader = SSEUploader(sse_probes[0]["statsUrl"], sse_probes[0]["postUrl"], ui)

        # controller = SimpleUploadController(counter, ui)
        # simple_probes = SimpleUploader.select_probes(config)
        # simple_uploader = SimpleUploader(simple_probes[0]["url"], counter, ui, controller)

        # sse_status = Event()
        # stop = Event()
        final_frame: FinalFrame | None = None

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
                        ui.set_debug_context("Workers", len(workers))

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
                                    workers.append(session.spawn_worker(pool))
                                else:
                                    keep_spawn_workers = False

                                prev_bytes_read, prev_measure_at, prev_instant_speed = (
                                    bytes_read,
                                    now,
                                    instant_speed,
                                )

                        if now >= next_session_tick_at:
                            session.tick(now)
                            next_session_tick_at = now + SESSION_TICK_INTERVAL_S

                finally:
                    # gracefully stop workers
                    session.stop()

                for worker in workers:
                    worker.result()
        finally:
            # cleanup resources
            session.cleanup()

        if final_frame is not None:
            ui.report_progress(
                100, final_frame.bytes_read, final_frame.speed, 0, force=True
            )

    @staticmethod
    def prepare_session(config: YandexConfig, ui: UI) -> MeasurementSession:
        probes = SSEUploader.select_probes(config)

        return SSESession.prepare(probes[0], ui)

        # try:
        #     return SSESession.prepare(probes[0], ui)
        # except:
        #     pass


class SimpleUploadController:
    """Управляет размером посылаемых запросов"""

    PERIOD_DURATION = 1.2
    INITIAL_BODY_SIZE = 30 * 1024
    MIN_BODY_SIZE = 8 * 1024
    MAX_BODY_SIZE = 16 * 1024 * 1024

    def __init__(self, progress_counter: ProgressCounter, ui: UI) -> None:
        self._progress_counter = progress_counter
        self._ui = ui
        self._period_started_at: float | None = None
        self._current_size = self.INITIAL_BODY_SIZE
        self._completed_requests_per_period = 0
        self._lock = Lock()

    def tick(self) -> None:
        with self._lock:
            snap = self._progress_counter.snapshot()
            if snap.first_byte_at is None:
                return

            if self._period_started_at is None:
                self._period_started_at = snap.first_byte_at
            if snap.now < self._period_started_at + self.PERIOD_DURATION:
                return

            elapsed = snap.now - self._period_started_at
            rate = self._completed_requests_per_period / elapsed
            self._ui.set_debug_context("Upload rate", rate)
            self._ui.set_debug_context("POST body size, KB", self._current_size / 1_000)
            if rate > 10:
                self._current_size = min(self.MAX_BODY_SIZE, self._current_size * 2)
            elif 0 < rate < 4:
                self._current_size = max(
                    self.MIN_BODY_SIZE, int(self._current_size * 0.75)
                )

            self._completed_requests_per_period = 0
            self._period_started_at = snap.now

    def complete(self) -> None:
        with self._lock:
            self._completed_requests_per_period += 1

    def current_size(self) -> int:
        return self._current_size


class SimpleUploader:
    """Upload manager"""

    # TODO: use requests lib?
    def __init__(
        self,
        url: str,
        counter: ProgressCounter,
        ui: UI,
        controller: SimpleUploadController,
    ):
        self._parsed_url = urlsplit(url)
        self._counter = counter
        self._ui = ui
        self._multipart_cache: dict[int, MultipartParams] = {}
        self._controller = controller

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        probes = (probe for probe in config["upload"]["probes"] if probe["url"])
        return sorted(probes, key=lambda probe: bool(probe.get("timeout")))

    def upload(self, stop: Event) -> None:
        connection = ConnectionUtils.create_connection(self._parsed_url)
        target = ConnectionUtils.target_url(self._parsed_url)

        try:
            while not stop.is_set():
                params = self._generate_multipart_params(
                    self._controller.current_size()
                )
                connection.request(
                    "POST",
                    target,
                    headers={
                        "Content-Type": f"multipart/form-data; boundary={params.boundary}",
                        "Content-Length": len(params.body()),
                    },
                )

                for chunk in params.iter_chunks(CHUNK_SIZE):
                    if not stop.is_set():
                        connection.send(chunk)
                    else:
                        return

                with connection.getresponse() as response:
                    if response.status != 200:
                        raise ServerResponseError(
                            f"HTTP {response.status} {response.reason}, ожидался 200 ОК"
                        )

                    response.read()
                    if not stop.is_set():
                        self._counter.increment_bytes(len(params.payload))
                        self._controller.complete()
        finally:
            connection.close()

    def _generate_multipart_params(self, size: int) -> MultipartParams:
        if size in self._multipart_cache:
            return self._multipart_cache[size]
        else:
            self._multipart_cache.clear()

            payload = os.urandom(size)
            boundary = uuid4().hex
            prefix = (
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="data"; filename="blob"\r\n'
                "Content-Type: application/octet-stream\r\n"
                "\r\n"
            ).encode("ascii")
            suffix = f"\r\n--{boundary}--\r\n".encode("ascii")
            params = MultipartParams(
                boundary=boundary, payload=payload, prefix=prefix, suffix=suffix
            )

            return params


class SSESessionUnavailable(Exception):
    pass


class SSESession:
    def __init__(
        self,
        sse_connection: HTTPSConnection,
        sse_socket: socket,
        sse_response: HTTPResponse,
        probe: UploadProbe,
        ui: UI,
    ):
        self._stats_connection = sse_connection
        self._stats_socket = sse_socket
        self._stats_response = sse_response
        self._parsed_post_url = urlsplit(probe["postUrl"])
        self._ui = ui
        self._progress_counter = ProgressCounter()
        self._stats_worker: Future[None] | None
        self._stop = Event()

    @classmethod
    def prepare(cls, probe: UploadProbe, ui: UI) -> MeasurementSession:
        parsed_stats_url = urlsplit(probe["statsUrl"])

        connection = ConnectionUtils.create_connection(parsed_stats_url)
        target = ConnectionUtils.target_url(parsed_stats_url)

        response: HTTPResponse | None = None

        try:
            connection.connect()
            sse_socket = connection.sock
            connection.request("GET", target, headers={"Accept": "text/event-stream"})
            response = connection.getresponse()

            if response.status != 200:
                raise SSESessionUnavailable()
            if not response.getheader("Content-Type", "").startswith(
                "text/event-stream"
            ):
                raise SSESessionUnavailable()

            return cls(connection, sse_socket, response, probe, ui)
        except:
            if response:
                response.close()
            connection.close()
            raise

    def start(self, pool: ThreadPoolExecutor) -> None:
        self._stats_worker = pool.submit(self._start_stats_worker)

    def _start_stats_worker(self) -> None:
        started_at = time.perf_counter()
        last_stats_received_at = started_at
        try:
            while not self._stop.is_set():
                line = self._stats_response.readline()
                if not line or self._stop.is_set():
                    break

                # target line:
                # b'data: {"k":"u","b":508044,"i":50,"t":1796899245506}\n'
                # but could be as well just:
                # b'\n'
                if line.startswith(b"data:"):
                    try:
                        stats = json.loads(line[5:])
                    except ValueError:
                        continue

                    if stats.get("k") != "u":
                        continue

                    bytes_count = stats.get("b")
                    if type(bytes_count) is int and bytes_count > 0:
                        self._progress_counter.increment_bytes(bytes_count)
                        last_stats_received_at = time.perf_counter()
        finally:
            self._ui.set_debug_context(
                "SSE stats",
                f"SSE was opened for: {time.perf_counter() - started_at:0.2f}s, "
                f"last_stats_received after: {last_stats_received_at - started_at:0.2f}s",
            )

    def check_health(self) -> None:
        if self._stats_worker and self._stats_worker.done() and not self._stop.is_set():
            raise ServerResponseError("Поток статистики завершился до конца замера")

    def _generate_multipart_params(self, size: int) -> MultipartParams:
        payload = os.urandom(size)
        boundary = uuid4().hex
        prefix = (
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="data"; filename="blob"\r\n'
            "Content-Type: application/octet-stream\r\n"
            "\r\n"
        ).encode("ascii")
        suffix = f"\r\n--{boundary}--\r\n".encode("ascii")
        params = MultipartParams(
            boundary=boundary, payload=payload, prefix=prefix, suffix=suffix
        )

        return params

    def upload(self, stop: Event) -> None:
        connection = ConnectionUtils.create_connection(self._parsed_post_url)
        target = ConnectionUtils.target_url(self._parsed_post_url)

        try:
            while not stop.is_set():
                params = self._generate_multipart_params(50 * 1024 * 1024)
                connection.request(
                    "POST",
                    target,
                    headers={
                        "Content-Type": f"multipart/form-data; boundary={params.boundary}",
                        "Content-Length": len(params.body()),
                    },
                )

                for chunk in params.iter_chunks(CHUNK_SIZE):
                    if not stop.is_set():
                        connection.send(chunk)
                    else:
                        return

                with connection.getresponse() as response:
                    if response.status != 200:
                        raise ServerResponseError(
                            f"HTTP {response.status} {response.reason}, ожидался 200 ОК"
                        )

                    response.read()
        finally:
            connection.close()

    def tick(self, now: float) -> None:
        pass

    def spawn_worker(self, pool: ThreadPoolExecutor) -> Future[None]:
        return pool.submit(self.upload, self._stop)

    def snapshot(self) -> CounterSnapshot:
        return self._progress_counter.snapshot()

    def _interrupt_stats_read(self) -> None:
        # Unblock readline() even if the server has stopped sending events.
        with suppress(OSError):
            self._stats_socket.shutdown(SHUT_RDWR)

    def stop(self) -> None:
        self._stop.set()
        self._interrupt_stats_read()

    def cleanup(self) -> None:
        try:
            self._stats_response.close()
        finally:
            self._stats_connection.close()


SSEStatus = Literal["in-flight", "succeed", "failed"]


class SSEUploader:
    def __init__(self, stats_url: str, post_url: str, ui: UI):
        self._parsed_post_url = urlsplit(post_url)
        self._parsed_stats_url = urlsplit(stats_url)
        self._ui = ui
        self._stats_socket: socket | None = None
        self.sse_status: SSEStatus = "in-flight"

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        return [
            probe
            for probe in config["upload"]["probes"]
            if probe["postUrl"] and probe["statsUrl"] and not probe.get("timeout")
        ]

    def interrupt_stats_read(self) -> None:
        if self._stats_socket is not None:
            # Unblock readline() even if the server has stopped sending events.
            with suppress(OSError):
                self._stats_socket.shutdown(SHUT_RDWR)

    def establish_sse(
        self, progress_counter: ProgressCounter, sse_status: Event, stop: Event
    ) -> None:
        connection = ConnectionUtils.create_connection(self._parsed_stats_url)
        target = ConnectionUtils.target_url(self._parsed_stats_url)

        try:
            connection.connect()
            self._stats_socket = connection.sock
            connection.request("GET", target, headers={"Accept": "text/event-stream"})

            with connection.getresponse() as response:
                if response.status != 201:
                    self.sse_status = "failed"
                    sse_status.set()
                    return

                    # self._connection_is_being_established = False
                    # sse_failed.set()
                    # raise ServerResponseError(
                    #     f"HTTP {response.status} {response.reason}, ожидался 200 ОК"
                    # )
                if not response.getheader("Content-Type", "").startswith(
                    "text/event-stream"
                ):
                    self.sse_status = "failed"
                    sse_status.set()
                    return
                    # sse_failed.set()
                    # raise ValueError("Статистика загрузки должна быть event stream")

                # sse_ready.set()
                self.sse_status = "succeed"
                sse_status.set()
                started_at = time.perf_counter()
                last_stats_received_at = started_at
                try:
                    while not stop.is_set():
                        line = response.readline()
                        if not line or stop.is_set():
                            break

                        # target line:
                        # b'data: {"k":"u","b":508044,"i":50,"t":1796899245506}\n'
                        # but could be as well just:
                        # b'\n'
                        if line.startswith(b"data:"):
                            try:
                                stats = json.loads(line[5:])
                            except ValueError:
                                continue

                            if stats.get("k") != "u":
                                continue

                            bytes_count = stats.get("b")
                            if type(bytes_count) is int and bytes_count > 0:
                                progress_counter.increment_bytes(bytes_count)
                                last_stats_received_at = time.perf_counter()
                finally:
                    self._ui.set_debug_context(
                        "SSE stats",
                        f"SSE was opened for: {time.perf_counter() - started_at:0.2f}s, "
                        f"last_stats_received after: {last_stats_received_at - started_at:0.2f}s",
                    )
        except OSError, HTTPException:
            if not stop.is_set():
                raise
        finally:
            connection.close()
