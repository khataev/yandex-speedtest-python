import time
from http.client import HTTPException, HTTPSConnection
from urllib.parse import urlsplit

from config_client import LatencyProbe
from errors import LatencyConnectionError
from interfaces import UI

from .connection_utils import ConnectionUtils


class LatencySession:
    def __init__(self, probe: LatencyProbe, ui: UI) -> None:
        self._parsed_url = urlsplit(probe["url"])
        self._ui = ui
        self._connection: HTTPSConnection | None = None

    def start(self) -> None:
        self.print_probe_info()
        self._connection = ConnectionUtils.create_connection(self._parsed_url)
        self._connection.connect()

    def stop(self) -> None:
        if self._connection is not None:
            self._connection.close()

    def make_request(self) -> float | None:
        if self._connection is None:
            raise LatencyConnectionError()

        target = ConnectionUtils.target_url(self._parsed_url)
        start_at = time.perf_counter()
        result: float | None = None

        try:
            self._connection.request("GET", target)
            with self._connection.getresponse() as response:
                if response.status == 200:
                    result = time.perf_counter() - start_at

                response.read()
                return result
        except OSError, HTTPException:
            return result

    def print_probe_info(self) -> None:
        self._ui.set_debug_context("🖥️  Сервер задержки", self._parsed_url)
