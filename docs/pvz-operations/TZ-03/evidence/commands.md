# Команды (Linux, OpenSSL, Python с pytest)

Из корня базы с наложенными тремя дельтами:

```sh
export PYTHONDONTWRITEBYTECODE=1
python tools/agent-lab/test_copy_agent.py -q
python tools/agent-lab/test_opening_agent.py -q
python tools/agent-lab/test_cloud_agent.py -q
export PYTHONPATH="$PWD"
(cd tools/agent-lab && python -m unittest -q test_collectors test_delivery test_receiver)
PVZ_CONFIG_PATH="$MOCK_PRODUCTION_INI" python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests
git diff --check
```

`MOCK_PRODUCTION_INI` задаёт синтетический профиль для исторических тестов с заглушками, не путь к рабочему ПВЗ. Сводка [loopback](loopback.json) содержит наблюдения, проверенные assert-ами; UUID и квитанции обезличены, ключи отсутствуют. Фактически: Copy 9; Opening 3; Cloud 3; collectors/delivery/receiver 17; legacy cameras 77 + 19 subtests. Windows/Corteza и рабочие архивы не запускались.
