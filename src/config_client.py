import ipaddress
import json
from http.client import HTTPException
from typing import Literal, NotRequired, TypedDict
from urllib.request import Request, urlopen

from pydantic import TypeAdapter, ValidationError


class LatencyProbe(TypedDict):
    url: str


class DownloadProbe(TypedDict):
    url: str
    timeout: NotRequired[int]


class UploadProbe(TypedDict):
    url: str
    postUrl: str
    statsUrl: str
    websocketUrl: str
    timeout: NotRequired[int]


class ProbesConfig[ProbeType](TypedDict):
    probes: list[ProbeType]


class YandexConfig(TypedDict):
    latency: ProbesConfig[LatencyProbe]
    download: ProbesConfig[DownloadProbe]
    upload: ProbesConfig[UploadProbe]


class ConfigLoadError(RuntimeError):
    pass


class YandexConfigClient:
    """Yandex API client"""

    def __init__(self) -> None:
        self._config: YandexConfig | None = None
        self._config_adapter: TypeAdapter[YandexConfig] = TypeAdapter(YandexConfig)

    def _fetch_config(self) -> YandexConfig:
        try:
            url = "https://yandex.ru/internet/api/v0/get-probes"
            with urlopen(url, timeout=5) as response:
                data = response.read()
        except (OSError, HTTPException) as exc:
            raise ConfigLoadError("Не удалось загрузить конфигурацию") from exc

        try:
            return self._config_adapter.validate_json(data, strict=True)
        except ValidationError as exc:
            raise ConfigLoadError("Сервер вернул некорректную конфигурацию") from exc

    def get_probes_config(self) -> YandexConfig:
        if self._config is None:
            self._config = self._fetch_config()
        return self._config

    def _get_ip(self, type: Literal["ipv4", "ipv6"]) -> str | None:
        fallback = None
        try:
            url = f"https://{type}-internet.yandex.net/api/v0/ip"
            headers = {
                "Origin": "https://yandex.ru",
                "Referer": "https://yandex.ru/internet/",
            }
            request = Request(url, headers=headers)
            with urlopen(request, timeout=5) as response:
                value = json.load(response)
                address = ipaddress.ip_address(value)

                return (
                    str(value)
                    if address.is_global and not address.is_multicast
                    else fallback
                )
        except OSError, HTTPException, ValueError:
            return fallback

    def get_ip_v4(self) -> str | None:
        return self._get_ip("ipv4")

    def get_ip_v6(self) -> str | None:
        return self._get_ip("ipv6")
