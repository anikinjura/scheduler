# Команды (Linux)

Вход 7b91f75295b4015d83dd7d12f0856b062fbc12fc плюс проверенный ZIP CloudMonitor. OpenSSL и Python venv; из корня:

```sh
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD"
python tools/agent-lab/test_opening_agent.py
python tools/agent-lab/test_cloud_agent.py
PVZ_CONFIG_PATH="$MOCK_PRODUCTION_INI" python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests
(cd tools/agent-lab && python -m unittest -q test_delivery test_receiver)
```

Никаких рабочих путей. Прогон Opening включает отказ чужого host, точные UTC значения (вчерашний boot и исторический sample отдельно), смену карты при ожидающей очереди, чужой route и production send reject. После смены остаются два уникальных сообщения в inbox, а bytes и receipt первой ревизии совпадают. См. [трассу](loopback.json).
