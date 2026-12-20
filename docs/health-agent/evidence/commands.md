# Проверка на чистой рабочей копии

Исходник: `34e8b609f70c54bbf5eac938e14752db08e86526`. Linux и OpenSSL, synthetic fixtures, настоящий HTTPS IPv4 loopback.

```sh
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD" python tools/agent-lab/test_health_agent.py
PVZ_CONFIG_PATH="$MOCK_PRODUCTION_INI" PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/system/tests -k 'not test_updater_script'
```

Новый поток: 3 PASS, включая независимые CLI процессы, fault после COMMIT и переотправку; старые системные тесты: 38 PASS, 17 deselected. Включение рабочего расписания, Windows и Corteza исключены.

Третий тест отдельно проверяет sampled → timeout → recovery, сохранение старого измерения без отката актуальной проекции, отказ опоздавшего ACK и идентичные байты после новой аренды.
