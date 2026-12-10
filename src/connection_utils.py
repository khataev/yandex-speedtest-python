from http.client import HTTPSConnection
from urllib.parse import SplitResult

from consts import CONNECTION_TIMEOUT


class ConnectionUtils:
    @staticmethod
    def create_connection(parsed_url: SplitResult[str]) -> HTTPSConnection:
        if parsed_url.scheme not in ["https"]:
            raise ValueError("Ссылка должна быть HTTPS")

        if parsed_url.hostname is None:
            raise ValueError("В ссылке должен быть указан хост")

        connection = HTTPSConnection(
            parsed_url.hostname, parsed_url.port, timeout=CONNECTION_TIMEOUT
        )

        return connection

    @staticmethod
    def target_url(parsed_url: SplitResult[str]) -> str:
        target = parsed_url.path or "/"
        if parsed_url.query:
            target += f"?{parsed_url.query}"

        return target
