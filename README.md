# Yandex Speedtest

Консольная утилита на Python для измерения входящей скорости интернета через API Яндекс Интернетометра. Утилита получает список тестовых файлов, выбирает один из них и скачивает его в несколько потоков. Во время замера в терминале отображаются прогресс, объём скачанных данных и скорость в Мбит/с.

## Запуск

Для запуска из корня проекта используется `uv`.

```sh
uv run --locked python speedtest.py
```

Флаг `--debug` включает отладочные сообщения и показывает число работающих потоков.

## Референсные реализации

- Python — [Beta-Blaze/yandex-internetometer-cli](https://github.com/Beta-Blaze/yandex-internetometer-cli)
- Go — [Master290/internetometer-cli](https://github.com/Master290/internetometer-cli)

Запланированные улучшения перечислены в [TODO.md](TODO.md).
