from typing import NotRequired, TypedDict
from urllib.request import urlopen

from pydantic import TypeAdapter


class Probe(TypedDict):
  url: str
  timeout: NotRequired[int]
class ProbesConfig(TypedDict):
  probes: list[Probe]
class YandexConfig(TypedDict):
  download: ProbesConfig
  upload: ProbesConfig

class YandexConfigClient:
  """Configuration manager"""

  def __init__(self) -> None:
    self._config: YandexConfig | None = None
    self._config_adapter: TypeAdapter[YandexConfig] = TypeAdapter(YandexConfig)

  def _fetch_config(self) -> YandexConfig:
    try:
      url = "https://yandex.ru/internet/api/v0/get-probes"
      with urlopen(url, timeout=5) as response:
        return self._config_adapter.validate_json(response.read(), strict=True)
    except Exception:
      raise Exception("Не удалось загрузить конфигурацию")

  def get_config(self) -> YandexConfig:
    if self._config is None:
      self._config = self._fetch_config()
    return self._config
