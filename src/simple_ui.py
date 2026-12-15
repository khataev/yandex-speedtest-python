import sys

from consts import MB


def report_progress(percentage: float) -> None:
    print(f"Прогресс: {percentage:.0f}%")


def report_success(
    total_bytes: int, average_request_duration_ms: float, bits_per_second: float
) -> None:
    print(f"Среднее время запроса: {average_request_duration_ms / 1000:.2f} с")
    print(f"Суммарный объём: {total_bytes / MB:.2f} МБ")
    print(f"Скорость скачивания: {bits_per_second / MB:.2f} Мбит/с")


def report_error(error: Exception) -> None:
    print(f"Ошибка: {error}", file=sys.stderr)
