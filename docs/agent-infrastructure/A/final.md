# A. Чек-лист после изменений

- [x] Сверены все layouts и Task 1 pause/ACK.
- [x] Общий адаптер на месте; публичные вызовы, DDL, миграции, порядок, физическая привязка и байты оставлены.
- [x] Проверена матрица четырёх layouts: scoped pause после переоткрытия, byte cap, expiry, чужой scope, fence старого токена, ACK marker rollback, точные байты.
- [x] Изолированная временна́я копия b06c3f7 с одним Task 1 + A: **70 PASS и 11 subtests**. Использованы синтетические INI, реальные TLS loopback для CLI, штатные mocks.

Команда: `python -m pytest -q -p no:cacheprovider scheduler_runner/agent/tests/test_outbox.py scheduler_runner/tasks/reports/tests/test_{kpi_sqlite_store,camera_sqlite_migration}.py scheduler_runner/tasks/edge_capture/test_store.py tools/agent-lab/test_{durable_delivery_pause,delivery_status,camera_agent,cleanup_agent,cloud_agent,copy_agent,health_agent,opening_agent,update_agent,edge_delivery,kpi_delivery,delivery}.py`

Параллельная сборка B на момент первого запуска была промежуточной; в ней возникал NameError камеры отсутствующего validate_message. Он не относится к A, в изолированной копии не воспроизвёлся. Для выпуска нужен итоговый прогон совмещённого дерева. Никаких боевых баз или внешних сетевых вызовов.
