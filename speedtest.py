import argparse
from urllib.parse import urlsplit
from http.client import HTTPConnection, HTTPSConnection
from typing import cast
import time
import sys


DOWNLOAD_ATTEMPTS = 10
CHUNK_SIZE = 65_536
MEGA_BYTES = 1_000_000
CONNECTION_TIMEOUT = 10

def calculate_bits_per_second(byte_count: int, duration_ms: float) -> float:
  return (byte_count * 8) / (duration_ms / 1000)

def report_progress(percentage: float) -> None:
  print(f"Прогресс: {percentage:.0f}%")

def report_success(total_bytes: int, average_request_duration_ms: float, bits_per_second: float) -> None:
  print(f"Среднее время запроса: { average_request_duration_ms / 1000 :.2f} с")
  print(f"Суммарный объём: { total_bytes / MEGA_BYTES:.2f} МБ")
  print(f"Скорость скачивания: { bits_per_second / MEGA_BYTES :.2f} Мбит/с")

def report_error(error: Exception) -> None:
  print(f"Ошибка: {error}", file=sys.stderr)
  
def download_once(connection: HTTPConnection, path: str) -> tuple[float, int]:
  start_ns = time.monotonic_ns()

  connection.request("GET", path)
  response = connection.getresponse()

  if response.status != 200:
    raise Exception(f"HTTP {response.status} {response.reason}, ожидался 200 ОК")

  bytes_read = 0
  chunk_number = 0
  while chunk := response.read(CHUNK_SIZE):
    chunk_number += 1
    bytes_read += len(chunk)

  if bytes_read == 0:
    raise Exception("Пустое тело ответа")

  elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000
  return elapsed_ms, bytes_read

def measure_speed(url: str) -> None:
  url_parts = urlsplit(url)
  if url_parts.scheme not in ['http', 'https']:
    raise Exception("Ссылка должна быть HTTP или HTTPS")
  host = url_parts.hostname
  if host is None:
    raise ValueError("В ссылке должен быть указан хост")

  connection_class = HTTPSConnection if url_parts.scheme == 'https' else HTTPConnection
  connection = connection_class(host, url_parts.port, timeout=CONNECTION_TIMEOUT)

  total_bytes_read, total_elapsed_ms = 0, 0.0
  for attempt in range(DOWNLOAD_ATTEMPTS):
    elapsed_ms, bytes_read = download_once(connection, url_parts.path)
    total_bytes_read += bytes_read
    total_elapsed_ms += elapsed_ms
    report_progress((attempt + 1)/ DOWNLOAD_ATTEMPTS * 100)

  report_success(
    total_bytes_read,
    total_elapsed_ms / DOWNLOAD_ATTEMPTS, 
    calculate_bits_per_second(total_bytes_read, total_elapsed_ms)
  )

def main() -> int:
  parser = argparse.ArgumentParser(description="""
  Измерение входящей скорости интернета

  Использование: python3 speedtest.py <url>
  Укажите прямой HTTP(S)-адрес файла. Утилита скачает его 10 раз подряд и выведет
  среднее время запроса, суммарный объём и скорость скачивания.

  --help  Показать справку
  """,
  formatter_class=argparse.RawDescriptionHelpFormatter)
  parser.add_argument("url", help="URL к файлу для скачивания")
  url = cast(str, parser.parse_args().url)

  try:
    measure_speed(url)
    return 0
  except Exception as error:
    report_error(error)
    return 1

raise SystemExit(main())
