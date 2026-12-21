# Проверка (Linux, OpenSSL, Python и pytest)

Из корня принятой базы с двумя дельтами и этой:

```sh
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD"
python tools/agent-lab/test_delivery_status.py -q
python tools/agent-lab/test_cleanup_agent.py -q
python tools/agent-lab/test_update_agent.py -q
(cd tools/agent-lab && python -m unittest -q test_delivery test_receiver test_health_agent)
PVZ_CONFIG_PATH="$MOCK_PRODUCTION_INI" python -m pytest -q -p no:cacheprovider \
  scheduler_runner/tasks/system/tests scheduler_runner/tasks/reports/tests/test_kpi_sqlite_store.py \
  scheduler_runner/tasks/reports/tests/test_camera_sqlite_migration.py
```

Диагностика: 9 тестов, Cleanup: 4, Updater: 3, старые sender/receiver/health: 20, system+KPI+camera SQLite: 67 + 5 subtests. `MOCK_PRODUCTION_INI` — только синтетический профиль для исторических заглушек. Полный сценарий смотрите в [трассе](loopback.json); он проверяет ACK lost/restart той же локальной очереди, даже когда приёмник недоступен. Число ожидающих и подтверждение не подменены содержимым квитанции.
