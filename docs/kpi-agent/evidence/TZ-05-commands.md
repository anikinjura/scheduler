# Приёмочный прогон ТЗ‑05

Проверено в чистой временной копии `git archive b48fecb`, Linux, Python venv с установленными зависимостями для старых тестов, OpenSSL. `$py` ниже — путь к Python этого окружения, `$temp` — отдельная временная папка, `$repo` — корень чистой копии. Внешних вызовов Ozon, Google и Corteza нет. Выставьте `PYTHONPATH="$repo" PYTHONDONTWRITEBYTECODE=1`; команды из корня:

```sh
printf '[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=test\n' > "$temp/test.ini"
printf '[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=production\n' > "$temp/production.ini"
"$py" tools/agent-lab/test_kpi_delivery.py
PVZ_CONFIG_PATH="$temp/test.ini" "$py" tools/agent-lab/test_shutdown_safety.py
(cd tools/agent-lab && "$py" -m unittest -q test_delivery test_receiver test_acceptance_synthetic test_pipeline_contract test_pipeline_store test_one_agent_db test_collectors)
PVZ_CONFIG_PATH="$temp/production.ini" "$py" -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests
PVZ_CONFIG_PATH="$temp/production.ini" "$py" -m unittest -q scheduler_runner.tasks.reports.tests.test_reports_processor_orchestrator scheduler_runner.tasks.reports.tests.test_kpi_local
set --
for test_file in scheduler_runner/tasks/reports/tests/test_*.py; do
  module=$(printf '%s' "${test_file%.py}" | tr / .)
  set -- "$@" "$module"
done
PVZ_CONFIG_PATH="$temp/test.ini" "$py" -m unittest "$@"
```

Последняя команда передаёт квалифицированные имена модулей: простой discovery в каталоге тестов не подходит из-за относительных импортов. В suites старых камер production только фиктивный: shutdown и другие действия подменены. Запрет shutdown отдельно проверён с test INI. Среда Linux; нет заявленной работоспособности на нативной Windows или в Corteza.

| Набор | Результат |
|---|---|
| Фактический TLS IPv4 loopback, CLI-процессы и SQLite | 1 PASS, [обезличенный вывод и SQL](TZ-05-loopback.json). |
| Защита от shutdown в test | 1 PASS. |
| Общий транспорт, старая камера/SQLite и синтетическая приёмка | 30 PASS в итоговом прогоне. В baseline один раз multiprocessing-случай дал `unsafe SQLite path`; четыре повтора и приёмочный прогон прошли, причину нестабильности не установили. |
| Старые тесты камеры с фиктивным production | 56 PASS. |
| Старый reports route и локальный KPI с production-подменами | 32 PASS. |
| Полный набор отчётного домена (включая KPI) | 263 PASS. |

Продакшн-проверку подтверждают `test_main_single_uses_single_date_facade` (старый маршрут) и `test_production_no_fixture_and_stub_dispatch` (локальный маршрут: вызов коллекции замокан, попытка uploader/уведомлений считается ошибкой). Сравнение со срезом S4: XML, расписания и обновлятор не менялись; запуск CLI теста не регистрирует задачу.
