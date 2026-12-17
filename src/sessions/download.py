from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from urllib.parse import urlsplit

from config_client import DownloadProbe, YandexConfig
from consts import KiB
from errors import ServerResponseError
from interfaces import UI, MeasurementSession
from progress import CounterSnapshot, ProgressCounter

from .connection_utils import ConnectionUtils


class DownloadSession:
    def __init__(self, probe: DownloadProbe, ui: UI) -> None:
        self._probe = probe
        self._ui = ui
        self._progress_counter = ProgressCounter()
        self._stop = Event()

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
    def prepare(cls, probe: DownloadProbe, ui: UI) -> MeasurementSession:
        return cls(probe, ui)

    def name(self) -> str:
        return "Входящий канал"

    def print_probe_info(self) -> None:
        self._ui.set_debug_context("🖥️  Сервер входящего трафика", self._probe["url"])

    def start(self, pool: ThreadPoolExecutor) -> None:
        pass

    def stop(self) -> None:
        self._stop.set()

    def cleanup(self) -> None:
        pass

    def _download(self, stop: Event) -> None:
        parsed_url = urlsplit(self._probe["url"])
        connection = ConnectionUtils.create_connection(parsed_url)
        target = ConnectionUtils.target_url(parsed_url)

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
                    while not stop.is_set() and (chunk := response.read(64 * KiB)):
                        bytes_read += len(chunk)
                        self._progress_counter.increment_bytes(len(chunk))
            finally:
                connection.close()

            # TODO: нужно ли нам обрабатывать этот случай? При обрыве соединения ожидаю исключение от самой библиотеки?
            if bytes_read == 0 and not stop.is_set():
                raise ServerResponseError("Пустое тело ответа")

    def spawn_worker(self, pool: ThreadPoolExecutor) -> Future[None]:
        return pool.submit(self._download, self._stop)

    def tick(self) -> None:
        pass

    def snapshot(self) -> CounterSnapshot:
        return self._progress_counter.snapshot()

    def check_health(self) -> None:
        pass
