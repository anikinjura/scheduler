# Команды (Linux, синтетические данные)

Вход: d0d18b3f6324e83ee76de68131535a369f553be6 + проверенный ZIP Cleanup. OpenSSL, Python и pytest в venv, фиктивный production INI для старых тестов. Из корня:

```sh
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD"
python tools/agent-lab/test_update_agent.py
python tools/agent-lab/test_cleanup_agent.py
PVZ_CONFIG_PATH="$MOCK_PRODUCTION_INI" python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/system/tests
(cd tools/agent-lab && python -m unittest -q test_delivery test_receiver)
```

Результат: 3 новых теста updater, 4 Cleanup, 55 system (включая 17 старых updater с двумя исправленными прежними исключениями), 17 Sender/Receiver — PASS. Проверка production — подмены Git/exec и синтетическая локальная очередь, а не рабочая операция. [Трасса](loopback.json).
