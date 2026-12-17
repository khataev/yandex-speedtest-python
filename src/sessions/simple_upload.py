from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event, Lock
from urllib.parse import urlsplit

from config_client import UploadProbe, YandexConfig
from consts import KiB
from errors import ServerResponseError
from interfaces import UI, MeasurementSession
from progress import CounterSnapshot, ProgressCounter

from .connection_utils import ConnectionUtils
from .multipart import MultipartFactory


class Controller:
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
        self._controller = Controller(self._progress_counter, ui)
        self._stop = Event()

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        probes = (probe for probe in config["upload"]["probes"] if probe["url"])
        return sorted(probes, key=lambda probe: bool(probe.get("timeout")))

    @classmethod
    def prepare(cls, probe: UploadProbe, ui: UI) -> MeasurementSession:
        return cls(probe, ui)

    def name(self) -> str:
        return "Исходящий канал"

    def print_probe_info(self) -> None:
        self._ui.set_debug_context("🖥️  Сервер входящего трафика", self._probe["url"])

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

                for chunk in params.iter_chunks(64 * KiB):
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
