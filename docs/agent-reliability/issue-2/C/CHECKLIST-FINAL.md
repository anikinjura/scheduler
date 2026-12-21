# Final
- [x] Confirmed mode-dependent behavior at actual CopyScript guard before OS stub.
- [x] Destination hang and partial copy both verified: notify once, preserve exit 1, no OS call in test and exactly one mocked call in production.
- [x] Combined pytest: 20 passed per fake INI (test / production); diff --check PASS.
- [ ] Native OS shutdown, actual cloud archive and external notifications intentionally not exercised.

Command (once for each INI containing [DEFAULT], PVZ_ID=LAB-001 and explicit ENV_MODE):
```sh
PVZ_CONFIG_PATH="$fixture_ini" PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests/test_cloud_hang.py scheduler_runner/tasks/cameras/tests/test_copy_script.py tools/agent-lab/test_shutdown_safety.py
```
