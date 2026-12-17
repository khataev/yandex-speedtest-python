import json
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from http.client import BadStatusLine, HTTPResponse, HTTPSConnection, LineTooLong
from socket import SHUT_RDWR, socket
from threading import Event
from urllib.parse import urlsplit

from config_client import UploadProbe, YandexConfig
from consts import MB
from errors import ServerResponseError, SSEConnectionEstablishError
from interfaces import UI, MeasurementSession
from progress import CounterSnapshot, ProgressCounter

from .connection_utils import ConnectionUtils
from .multipart import MultipartFactory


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
        self._probe = probe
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

    def name(self) -> str:
        return "Исходящий канал (SSE)"

    def print_probe_info(self) -> None:
        self._ui.set_debug_context(
            "🖥️  Сервер статистики исходящего трафика", self._probe["statsUrl"]
        )
        self._ui.set_debug_context(
            "🖥️  Сервер исходящего трафика", self._probe["postUrl"]
        )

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
                "*️⃣  SSE статистика",
                f"Время жизни соединения: {time.perf_counter() - started_at:0.2f}с, "
                f"Время приема данных от сервера: {last_stats_received_at - started_at:0.2f}с",
            )

    def check_health(self) -> None:
        if self._stats_worker and self._stats_worker.done() and not self._stop.is_set():
            raise ServerResponseError("Поток статистики завершился до конца замера")

    def _upload(self, stop: Event) -> None:
        parsed_url = urlsplit(self._probe["postUrl"])
        connection = ConnectionUtils.create_connection(parsed_url)
        target = ConnectionUtils.target_url(parsed_url)

        try:
            make_multipart = MultipartFactory()
            while not stop.is_set():
                params = make_multipart(50 * MB)
                connection.request(
                    "POST",
                    target,
                    headers={
                        "Content-Type": f"multipart/form-data; boundary={params.boundary}",
                        "Content-Length": len(params.body()),
                    },
                )

                for chunk in params.iter_chunks(64 * 1024):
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
