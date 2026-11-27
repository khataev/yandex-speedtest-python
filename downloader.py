import time
from interfaces import UI
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT

from urllib.parse import urlsplit
from http.client import HTTPConnection, HTTPSConnection

from formulas import calculate_bits_per_second

class Downloader:
  """Download manager"""

  # TODO: use requests lib?
  def __init__(self, url: str, ui: UI):
    # self._url = url
    self._parsed_url = urlsplit(url)
    self._ui = ui

    if self._parsed_url.scheme not in ['http', 'https']:
      raise Exception("Ссылка должна быть HTTP или HTTPS")

    if self._parsed_url.hostname is None:
      raise ValueError("В ссылке должен быть указан хост")

    connection_class = HTTPSConnection if self._parsed_url.scheme == 'https' else HTTPConnection
    self._connection = connection_class(self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT)

  def download(self) -> tuple[float, int]:
    start_ns = time.monotonic_ns()

    self._connection.request("GET", self._parsed_url.path)
    response = self._connection.getresponse()

    if response.status != 200:
      raise Exception(f"HTTP {response.status} {response.reason}, ожидался 200 ОК")

    HUNDRED_PERCENTS = int(response.getheader("Content-Length"))

    if HUNDRED_PERCENTS == 0:
      raise Exception("Неверный заголовок Content-Length")

    bytes_read = 0
    chunk_number = 0
    while chunk := response.read(CHUNK_SIZE):
      chunk_number += 1
      bytes_read += len(chunk)
      speed = calculate_bits_per_second(bytes_read, (time.monotonic_ns() - start_ns) / 1_000_000)
      self._ui.report_progress(bytes_read/HUNDRED_PERCENTS*100, bytes_read, speed)

    self._ui.report_progress(bytes_read/HUNDRED_PERCENTS*100, bytes_read, speed, True)

    if bytes_read == 0:
      raise Exception("Пустое тело ответа")

    elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000
    return elapsed_ms, bytes_read
   