class ServerResponseError(RuntimeError):
    """Ответ сервера не позволяет выполнить замер скорости."""


class SSEConnectionEstablishError(Exception):
    """Установить SSE соединение не удалось"""


class NoSuitableSession(Exception):
    def __init__(self) -> None:
        super().__init__("Подходящий метод определения скорости не найден")


class LatencyConnectionError(ValueError):
    def __init__(self, message: str = "Соединение ещё не создано") -> None:
        super().__init__(message)
