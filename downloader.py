import time
from interfaces import UI
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT

from urllib.parse import urlsplit
from http.client import HTTPSConnection

from formulas import calculate_bits_per_second

from concurrent.futures import ThreadPoolExecutor
from threading import Lock, Event
class ProgressCounter:
  def __init__(self) -> None:
    self._lock = Lock()
    self._total_bytes_count = 0
    self._max = 0

  def increment_max(self, value: int) -> None:
    with self._lock:
      self._max += value

  def increment(self, bytes_count: int) -> None:
    with self._lock:
      self._total_bytes_count += bytes_count

  def total_bytes_count(self) -> int:
    with self._lock:
      return self._total_bytes_count

  def progress(self) -> int:
    with self._lock:
      return int(self._total_bytes_count / self._max * 100) if self._max > 0 else 0

class Downloader:
  """Download manager"""

  # TODO: use requests lib?
  def __init__(self, url: str, counter: ProgressCounter, ui: UI):
    self._parsed_url = urlsplit(url)
    self._counter    = counter
    self._ui         = ui

  @classmethod
  def run(cls, url: str, ui: UI) -> None:
    counter = ProgressCounter()
    downloader = cls(url, counter, ui)

    stop = Event()

    with ThreadPoolExecutor(max_workers=2) as pool:
      try:
        workers = {pool.submit(downloader.download, stop) for _ in range(2)}

        UI_UPDATE_INTERVAL_S = 0.5 # 500ms
        start_ns = time.perf_counter_ns()
        bytes_read = 0
        while workers and (now := time.perf_counter_ns()):
          for worker in tuple(workers):
            if worker.done():
              worker.result()
              workers.remove(worker)

          if workers:
            time.sleep(UI_UPDATE_INTERVAL_S)

            bytes_read = counter.total_bytes_count()
            speed = calculate_bits_per_second(bytes_read, (now - start_ns) / 1_000_000)
            ui.report_progress(counter.progress(), bytes_read, speed)

        speed = calculate_bits_per_second(bytes_read, (now - start_ns) / 1_000_000)
        ui.report_progress(counter.progress(), bytes_read, speed, True)

      finally:
        stop.set()


  def download(self, stop: Event) -> None:
    if self._parsed_url.scheme not in ['http', 'https']:
      raise Exception("Ссылка должна быть HTTP или HTTPS")

    if self._parsed_url.hostname is None:
      raise ValueError("В ссылке должен быть указан хост")

    connection = HTTPSConnection(self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT)
    connection.request("GET", self._parsed_url.path)
    response = connection.getresponse()

    if response.status != 200:
      raise Exception(f"HTTP {response.status} {response.reason}, ожидался 200 ОК")

    raw_length = response.getheader("Content-Length")

    if raw_length is None:
      raise Exception("Сервер не прислал Content-Length")

    content_length = int(raw_length)
    if content_length == 0:
      raise Exception("Сервер вернул пустое тело ответа")

    self._counter.increment_max(content_length)

    bytes_read = 0
    while not stop.is_set() and (chunk := response.read(CHUNK_SIZE)):
      bytes_read += len(chunk)
      self._counter.increment(len(chunk))

    # TODO: нужно ли нам обрабатывать этот случай? При обрыве соединения ожидаю исключение от самой библиотеки?
    if bytes_read == 0:
      raise Exception("Пустое тело ответа")
   