import argparse
from urllib.parse import urlsplit
from http.client import HTTPConnection, HTTPSConnection
from typing import cast
import time
from config_client import YandexConfigClient
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT, DOWNLOAD_ATTEMPTS

import formulas
from simple_ui import report_success, report_progress, report_error
import tui_ui
class SpeedTest:
  """SpeedTest runner"""

  def _setup(self):
    self._config = YandexConfigClient()


  def run(self):
    self._setup()

    probe = self._config.download_probe()
    if not probe:
      raise Exception("Сервер для скачивания не найден")

    self._measure_speed(probe["url"])
    
  def _download_once(self, connection: HTTPConnection, path: str) -> tuple[float, int]:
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
      tui_ui.report_progress(bytes_read, (time.monotonic_ns() - start_ns) / 1_000_000)

    if bytes_read == 0:
      raise Exception("Пустое тело ответа")

    elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000
    return elapsed_ms, bytes_read

  def _measure_speed(self, url: str) -> None:
    url_parts = urlsplit(url)
    if url_parts.scheme not in ['http', 'https']:
      raise Exception("Ссылка должна быть HTTP или HTTPS")
    host = url_parts.hostname
    if host is None:
      raise ValueError("В ссылке должен быть указан хост")

    connection_class = HTTPSConnection if url_parts.scheme == 'https' else HTTPConnection
    connection = connection_class(host, url_parts.port, timeout=CONNECTION_TIMEOUT)

    total_bytes_read, total_elapsed_ms = 0, 0.0
    for _ in range(DOWNLOAD_ATTEMPTS):
      elapsed_ms, bytes_read = self._download_once(connection, url_parts.path)
      total_bytes_read += bytes_read
      total_elapsed_ms += elapsed_ms

    report_success(
      total_bytes_read,
      total_elapsed_ms / DOWNLOAD_ATTEMPTS, 
      formulas.calculate_bits_per_second(total_bytes_read, total_elapsed_ms)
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
  # parser.add_argument("url", help="URL к файлу для скачивания")
  # url = cast(str, parser.parse_args().url)

  try:
    SpeedTest().run()
    return 0
  except KeyboardInterrupt:
    tui_ui.report_abort()
  except Exception as error:
    report_error(error)
    raise error
    return 1

raise SystemExit(main())
