import json
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from http.client import HTTPException, HTTPSConnection
from socket import SHUT_RDWR, socket
from threading import Event, Lock
from typing import NamedTuple
from urllib.parse import urlsplit

from config_client import DownloadProbe, UploadProbe, YandexConfig
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT
from formulas import calculate_bits_per_second
from interfaces import UI


class ServerResponseError(RuntimeError):
    """Ответ сервера не позволяет выполнить замер скорости."""


class CounterSnapshot(NamedTuple):
    now: float
    first_byte_at: float | None
    bytes_read: int
    progress: int


class FinalFrame(NamedTuple):
    bytes_read: int
    speed: float


class ProgressCounter:
    def __init__(self) -> None:
        self._lock = Lock()
        self._total_bytes_count = 0
        self._first_byte_at: float | None = None
        self._duration = 10

    def increment_bytes(self, bytes_count: int) -> None:
        with self._lock:
            if self._first_byte_at is None:
                self._first_byte_at = time.perf_counter()

            self._total_bytes_count += bytes_count

    def snapshot(self) -> CounterSnapshot:
        with self._lock:
            now = time.perf_counter()
            bytes_read = self._total_bytes_count
            first_byte_at = self._first_byte_at

        progress = (
            0
            if first_byte_at is None
            else min(100, int((now - first_byte_at) / self._duration * 100))
        )
        return CounterSnapshot(
            first_byte_at=first_byte_at,
            now=now,
            bytes_read=bytes_read,
            progress=progress,
        )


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
                start_at = time.perf_counter()
                next_ui_at, next_sample_at = (
                    start_at + UI_UPDATE_INTERVAL_S,
                    start_at + SPEED_EVAL_INTERVAL_S,
                )
                prev_bytes_read = 0
                prev_measure_at = start_at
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

                    next_update_at = min(next_ui_at, next_sample_at)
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

                    if first_byte_at and now >= next_ui_at:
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

                    if now >= next_sample_at:
                        instant_speed = calculate_bits_per_second(
                            bytes_read - prev_bytes_read, now - prev_measure_at
                        )

                        if (
                            keep_spawn_workers
                            and instant_speed > NEW_WORKER_MARGIN * prev_instant_speed
                        ):
                            workers.append(pool.submit(downloader.download, stop))
                        else:
                            keep_spawn_workers = False

                        prev_bytes_read, prev_measure_at, prev_instant_speed = (
                            bytes_read,
                            now,
                            instant_speed,
                        )
                        next_sample_at = now + SPEED_EVAL_INTERVAL_S

                for worker in workers:
                    worker.result()

            finally:
                stop.set()

        if final_frame is not None:
            ui.report_progress(
                100, final_frame.bytes_read, final_frame.speed, 0, force=True
            )

    def download(self, stop: Event) -> None:
        if self._parsed_url.scheme not in ["https"]:
            raise ValueError("Ссылка должна быть HTTPS")

        if self._parsed_url.hostname is None:
            raise ValueError("В ссылке должен быть указан хост")

        connection = HTTPSConnection(
            self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT
        )

        target = self._parsed_url.path or "/"
        if self._parsed_url.query:
            target += f"?{self._parsed_url.query}"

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


import os
from uuid import uuid4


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

    @classmethod
    def run(cls, config: YandexConfig, ui: UI) -> None:
        probes = cls.select_probes(config)
        if not probes:
            raise ValueError("Сервер для отправки данных не найден")

        counter = ProgressCounter()
        controller = SimpleUploadController(counter, ui)
        uploader = cls(probes[0]["url"], counter, ui, controller)

        stop = Event()
        final_frame: FinalFrame | None = None

        # TODO: how to calculate capacity?
        with ThreadPoolExecutor(max_workers=100) as pool:
            try:
                workers = [pool.submit(uploader.upload, stop)]

                # Sync calculation logic with SSE uploader
                NEW_WORKER_MARGIN = 1.05
                UI_UPDATE_INTERVAL_S = 0.1
                SPEED_EVAL_INTERVAL_S = 1.2
                CONTROLLER_TICK_INTERVAL_S = 0.25
                start_at = time.perf_counter()
                next_ui_at, next_sample_at, next_controller_tick_at = (
                    start_at + UI_UPDATE_INTERVAL_S,
                    start_at + SPEED_EVAL_INTERVAL_S,
                    start_at + CONTROLLER_TICK_INTERVAL_S,
                )
                prev_bytes_read = 0
                prev_measure_at = start_at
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

                    next_update_at = min(
                        next_ui_at, next_sample_at, next_controller_tick_at
                    )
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

                    if first_byte_at and now >= next_ui_at:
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

                    if now >= next_sample_at:
                        instant_speed = calculate_bits_per_second(
                            bytes_read - prev_bytes_read, now - prev_measure_at
                        )

                        if (
                            keep_spawn_workers
                            and instant_speed > NEW_WORKER_MARGIN * prev_instant_speed
                        ):
                            workers.append(pool.submit(uploader.upload, stop))
                        else:
                            keep_spawn_workers = False

                        prev_bytes_read, prev_measure_at, prev_instant_speed = (
                            bytes_read,
                            now,
                            instant_speed,
                        )
                        next_sample_at = now + SPEED_EVAL_INTERVAL_S

                    if now >= next_controller_tick_at:
                        controller.tick()
                        next_controller_tick_at = now + CONTROLLER_TICK_INTERVAL_S

                for worker in workers:
                    worker.result()

            finally:
                stop.set()

        if final_frame is not None:
            ui.report_progress(
                100, final_frame.bytes_read, final_frame.speed, 0, force=True
            )

    def upload(self, stop: Event) -> None:
        if self._parsed_url.scheme not in ["https"]:
            raise ValueError("Ссылка должна быть HTTPS")

        if self._parsed_url.hostname is None:
            raise ValueError("В ссылке должен быть указан хост")

        connection = HTTPSConnection(
            self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT
        )

        target = self._parsed_url.path or "/"
        if self._parsed_url.query:
            target += f"?{self._parsed_url.query}"

        try:
            while not stop.is_set():
                params = self._generate_multipart_params(
                    self._controller.current_size()
                )
                connection.request(
                    "POST",
                    target,
                    headers={
                        "Content-Type": f"multipart/form-data; boundary={params.boundary}"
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


class SSEUploader:
    def __init__(self, stats_url: str, post_url: str, ui: UI):
        self._parsed_post_url = urlsplit(post_url)
        self._parsed_stats_url = urlsplit(stats_url)
        self._ui = ui
        self._stats_socket: socket | None = None

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        return [
            probe
            for probe in config["upload"]["probes"]
            if probe["postUrl"] and probe["statsUrl"] and not probe.get("timeout")
        ]

    @classmethod
    def run(cls, config: YandexConfig, ui: UI) -> None:
        probes = cls.select_probes(config)
        if not probes:
            raise ValueError("Сервер для отправки данных не найден")

        sse_ready = Event()
        stop = Event()
        final_frame: FinalFrame | None = None

        uploader = cls(probes[0]["statsUrl"], probes[0]["postUrl"], ui)
        counter = ProgressCounter()

        with ThreadPoolExecutor(max_workers=100) as pool:
            try:
                sse_worker = pool.submit(
                    uploader.establish_sse, counter, sse_ready, stop
                )
                workers = [sse_worker, pool.submit(uploader.upload, sse_ready, stop)]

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
                    ui.set_debug_context("Workers", len(workers) - 1)

                    for worker in tuple(workers):
                        if worker.done():
                            worker.result()
                            if worker is sse_worker:
                                raise ServerResponseError(
                                    "Поток статистики завершился до конца замера"
                                )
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
                                    pool.submit(uploader.upload, sse_ready, stop)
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
                uploader._interrupt_stats_read()

            for worker in workers:
                worker.result()

        if final_frame is not None:
            ui.report_progress(
                100, final_frame.bytes_read, final_frame.speed, 0, force=True
            )

    def _interrupt_stats_read(self) -> None:
        if self._stats_socket is not None:
            # Unblock readline() even if the server has stopped sending events.
            with suppress(OSError):
                self._stats_socket.shutdown(SHUT_RDWR)

    def establish_sse(
        self, progress_counter: ProgressCounter, sse_ready: Event, stop: Event
    ) -> None:
        # extract validation
        if self._parsed_stats_url.scheme not in ["https"]:
            raise ValueError("Ссылка должна быть HTTPS")

        if self._parsed_stats_url.hostname is None:
            raise ValueError("В ссылке должен быть указан хост")

        target = self._parsed_stats_url.path or "/"
        if self._parsed_stats_url.query:
            target += f"?{self._parsed_stats_url.query}"

        connection = HTTPSConnection(
            self._parsed_stats_url.hostname,
            self._parsed_stats_url.port,
            timeout=CONNECTION_TIMEOUT,
        )
        try:
            if stop.is_set():
                return
            connection.connect()
            self._stats_socket = connection.sock
            if stop.is_set():
                return
            connection.request("GET", target, headers={"Accept": "text/event-stream"})

            with connection.getresponse() as response:
                if response.status != 200:
                    raise ServerResponseError(
                        f"HTTP {response.status} {response.reason}, ожидался 200 ОК"
                    )
                if not response.getheader("Content-Type", "").startswith(
                    "text/event-stream"
                ):
                    raise ValueError("Статистика загрузки должна быть event stream")

                sse_ready.set()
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

    def upload(self, sse_ready: Event, stop: Event) -> None:
        SSE_STREAM_CHECK_INTERVAL_S = 0.1

        while not sse_ready.is_set():
            if stop.wait(SSE_STREAM_CHECK_INTERVAL_S):
                return

        if self._parsed_post_url.scheme not in ["https"]:
            raise ValueError("Ссылка должна быть HTTPS")

        if self._parsed_post_url.hostname is None:
            raise ValueError("В ссылке должен быть указан хост")

        target = self._parsed_post_url.path or "/"
        if self._parsed_post_url.query:
            target += f"?{self._parsed_post_url.query}"

        connection = HTTPSConnection(
            self._parsed_post_url.hostname,
            self._parsed_post_url.port,
            timeout=CONNECTION_TIMEOUT,
        )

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
