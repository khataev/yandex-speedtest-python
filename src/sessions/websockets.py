import json
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event

from websockets.sync.client import ClientConnection, connect

from config_client import UploadProbe, YandexConfig
from consts import KiB
from errors import ServerResponseError
from interfaces import UI, MeasurementSession
from progress import CounterSnapshot, ProgressCounter


class WebsocketSession:
    def __init__(self, probe: UploadProbe, ui: UI) -> None:
        self._probe = probe
        self._ui = ui
        self._stop = Event()
        self._stats_workers: list[Future[None]] = []
        self._progress_counter = ProgressCounter()

    @staticmethod
    def select_probes(config: YandexConfig) -> list[UploadProbe]:
        return [
            probe
            for probe in config["upload"]["probes"]
            if probe["websocketUrl"] and probe.get("timeout")
        ]

    @classmethod
    def prepare(cls, probe: UploadProbe, ui: UI) -> MeasurementSession:
        return cls(probe, ui)

    def name(self) -> str:
        return "Исходящий канал (WS)"

    def print_probe_info(self) -> None:
        self._ui.set_debug_context(
            "🖥️  Сервер исходящего трафика", self._probe["websocketUrl"]
        )

    def start(self, pool: ThreadPoolExecutor) -> None:
        pass

    def stop(self) -> None:
        self._stop.set()

    def cleanup(self) -> None:
        pass

    def spawn_worker(self, pool: ThreadPoolExecutor) -> Future[None]:
        connection = connect(
            self._probe["websocketUrl"] + "&type=upload",
            close_timeout=1.0,
        )
        self._stats_workers.append(pool.submit(self._start_stats_worker, connection))
        return pool.submit(self._upload, connection)

    def tick(self) -> None:
        pass

    def snapshot(self) -> CounterSnapshot:
        return self._progress_counter.snapshot()

    def check_health(self) -> None:
        if (
            not self._stop.is_set()
            and self._stats_workers
            and all(worker.done() for worker in self._stats_workers)
        ):
            raise ServerResponseError("Поток статистики завершился до конца замера")

    def _start_stats_worker(self, connection: ClientConnection) -> None:
        while not self._stop.is_set():
            for line in connection:
                if not line or self._stop.is_set():
                    break

                # target line:
                # b'{"k":"u","b":508044,"i":50,"t":1796899245506}'

                try:
                    stats = json.loads(line)
                except ValueError:
                    continue

                if stats.get("k") != "u":
                    continue

                bytes_count = stats.get("b")
                if type(bytes_count) is int and bytes_count > 0:
                    self._progress_counter.increment_bytes(bytes_count)

    def _upload(self, connection: ClientConnection) -> None:
        try:
            chunk = bytes(64 * KiB)
            while not self._stop.is_set():
                connection.send(chunk)

        finally:
            connection.close()
