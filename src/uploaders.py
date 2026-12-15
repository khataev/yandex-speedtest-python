import json
import os
import time
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from http.client import BadStatusLine, HTTPResponse, HTTPSConnection, LineTooLong
from socket import SHUT_RDWR, socket
from threading import Event, Lock
from typing import NamedTuple
from urllib.parse import urlsplit
from uuid import uuid4

from config_client import UploadProbe, YandexConfig
from connection_utils import ConnectionUtils
from consts import CHUNK_SIZE
from errors import NoSuitableSession, ServerResponseError, SSEConnectionEstablishError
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

    def size(self) -> int:
        # len(bytes) is O(1)
        return len(self.payload)


class MultipartFactory:
    def __init__(self) -> None:
        self._params: MultipartParams | None = None

    def __call__(self, size: int) -> MultipartParams:
        if self._params is not None and self._params.size() == size:
            return self._params
        else:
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

            self._params = params

            return params


class Uploader:
    @staticmethod
    def run(config: YandexConfig, ui: UI) -> None:
        session = Uploader.prepare_session(config, ui)
        Uploader.run_measurement(session, ui)

    @staticmethod
    def run_measurement(session: MeasurementSession, ui: UI) -> None:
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
                            session.tick()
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


class SimpleSession:
    def __init__(self, probe: UploadProbe, ui: UI) -> None:
        self._probe = probe
        self._ui = ui
        self._progress_counter = ProgressCounter()
        self._controller = SimpleUploadController(self._progress_counter, ui)
        self._stop = Event()

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        probes = (probe for probe in config["upload"]["probes"] if probe["url"])
        return sorted(probes, key=lambda probe: bool(probe.get("timeout")))

    @classmethod
    def prepare(cls, probe: UploadProbe, ui: UI) -> MeasurementSession:
        return cls(probe, ui)

    def start(self, pool: ThreadPoolExecutor) -> None:
        pass

    def stop(self) -> None:
        self._stop.set()

    def cleanup(self) -> None:
        pass

    def _upload(self, stop: Event) -> None:
        parsed_url = urlsplit(self._probe["url"])
        connection = ConnectionUtils.create_connection(parsed_url)
        target = ConnectionUtils.target_url(parsed_url)

        try:
            make_multipart = MultipartFactory()
            while not stop.is_set():
                params = make_multipart(self._controller.current_size())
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
                        self._progress_counter.increment_bytes(len(params.payload))
                        self._controller.complete()
        finally:
            connection.close()

    def spawn_worker(self, pool: ThreadPoolExecutor) -> Future[None]:
        return pool.submit(self._upload, self._stop)

    def tick(self) -> None:
        self._controller.tick()

    def snapshot(self) -> CounterSnapshot:
        return self._progress_counter.snapshot()

    def check_health(self) -> None:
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

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        return [
            probe
            for probe in config["upload"]["probes"]
            if probe["postUrl"] and probe["statsUrl"] and not probe.get("timeout")
        ]

    @classmethod
    def prepare(cls, probe: UploadProbe, ui: UI) -> MeasurementSession:
        parsed_stats_url = urlsplit(probe["statsUrl"])

        connection = ConnectionUtils.create_connection(parsed_stats_url)
        target = ConnectionUtils.target_url(parsed_stats_url)

        response: HTTPResponse | None = None

        try:
            try:
                connection.connect()
                sse_socket = connection.sock
                connection.request(
                    "GET", target, headers={"Accept": "text/event-stream"}
                )
                response = connection.getresponse()
            # OSError — сетевые и системные сбои: таймаут (TimeoutError), сброс соединения (ConnectionResetError),
            # ошибка DNS (socket.gaierror), ошибки TLS (ssl.SSLError).
            #
            # BadStatusLine — getresponse() не смог разобрать первую строку HTTP-ответа. Сюда же относится RemoteDisconnected:
            # сервер закрыл соединение, не прислав ответа. Это не то же самое, что корректный HTTP-статус 503: его мы проверяем отдельно.
            #
            # LineTooLong — строка статуса или заголовка превысила лимит http.client, поэтому библиотека не смогла прочитать ответ.
            #
            # Родительский HTTPException не ловим, чтобы ошибки типа CannotSendRequest, который может означать, что мы сами неправильно используем соединение
            except (OSError, BadStatusLine, LineTooLong) as exc:
                raise SSEConnectionEstablishError() from exc

            if response.status != 200:
                raise SSEConnectionEstablishError()
            if not response.getheader("Content-Type", "").startswith(
                "text/event-stream"
            ):
                raise SSEConnectionEstablishError()

            return cls(connection, sse_socket, response, probe, ui)
        except BaseException:
            try:
                if response is not None:
                    response.close()
            finally:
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

    def _upload(self, stop: Event) -> None:
        connection = ConnectionUtils.create_connection(self._parsed_post_url)
        target = ConnectionUtils.target_url(self._parsed_post_url)

        try:
            make_multipart = MultipartFactory()
            while not stop.is_set():
                params = make_multipart(50 * 1024 * 1024)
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

    def tick(self) -> None:
        pass

    def spawn_worker(self, pool: ThreadPoolExecutor) -> Future[None]:
        return pool.submit(self._upload, self._stop)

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
