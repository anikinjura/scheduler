# Reproduce from checkout
```sh
lab=$(mktemp -d)
for mode in test production; do
  printf '[DEFAULT]\nPVZ_ID=LAB-001\nENV_MODE=%s\n' "$mode" > "$lab/$mode.ini"
  PVZ_CONFIG_PATH="$lab/$mode.ini" PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests/test_copy_script.py tools/agent-lab/test_shutdown_safety.py
done
(cd tools/agent-lab && PYTHONDONTWRITEBYTECODE=1 python -m unittest -q test_shutdown_safety)
```
Only two test modules changed. No restart/shutdown, real notification or network was exercised.
