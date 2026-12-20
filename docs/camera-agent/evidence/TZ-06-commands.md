# Прогон ТЗ‑06

Базовые регрессии: чистая временная копия принятого S5 с начальным acceptance-чек-листом (`git archive a9a0396`); повтор основного CLI после добавления assertions и отчёта выполнен в отдельной чистой копии `faa2a52`. Использовались Linux, Python venv с зависимостями репозитория и OpenSSL. Из корня чистой копии, `$py` — интерпретатор venv, `$test_ini` и `$mock_prod_ini` — отдельные синтетические INI режима test и production соответственно. Установить `PYTHONPATH="$PWD" PYTHONDONTWRITEBYTECODE=1`.

```sh
"$py" tools/agent-lab/test_camera_agent.py
"$py" tools/agent-lab/test_camera_file_delivery.py
"$py" tools/agent-lab/test_kpi_delivery.py
PVZ_CONFIG_PATH="$test_ini" "$py" tools/agent-lab/test_shutdown_safety.py
PVZ_CONFIG_PATH="$mock_prod_ini" "$py" -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests
(cd tools/agent-lab && "$py" -m unittest -q test_collectors test_delivery test_receiver test_acceptance_synthetic test_pipeline_store test_one_agent_db)
# Bash: полные имена модулей сохраняют корректный пакетный импорт.
modules=()
while IFS= read -r -d '' test; do
  test=${test%.py}
  modules+=("${test//\//.}")
done < <(find scheduler_runner/tasks/reports/tests -maxdepth 1 -name 'test_*.py' -print0 | sort -z)
PVZ_CONFIG_PATH="$test_ini" "$py" -m unittest "${modules[@]}"
```

Последнюю группу при приёмке запускал внешний helper по полным именам всех тестовых модулей (267). Камеры требуют фиктивный production INI для старых тестов, где попытка shutdown подменена; запрет shutdown проверен отдельно с test INI. Никакого рабочего запуска. В тесте camera_agent режим production проверен только с подменами.

| Группа | Результат |
|---|---|
| Новый CLI camera agent, отдельные процессы и HTTPS loopback | 3 PASS, [трасса](TZ-06-cli-loopback.json). |
| Эталон S3, временная камера БД, файл → TLS | 1 PASS, [трасса](TZ-03-loopback.json). |
| KPI sender на старой и общей SQLite | 2 PASS. |
| Запрет shutdown в test | 1 PASS. |
| Камеры | 75 PASS и 19 успешных subtests. |
| Legacy Store, общий sender/receiver и тесты полигона | 27 PASS. В более раннем baseline один многопроцессный тест эпизодически выдавал `unsafe SQLite path`; в текущем прогоне не воспроизведено, исправление не заявлено. Независимый прогон из S5: 37 тестов полного старого полигона PASS. |
| Полный отчётный домен, включая 4 проверки миграции | 267 PASS. |

Двоичная эквивалентность KPI проверена для столбцов ID/payload/state/attempts с v1 на v2 и backup, и до/после камерной доставки. Отдельные тесты миграции проверяют все состояния очереди, busy/ошибку и процесс kill до COMMIT, старую схему после отказа, backup, разделение аренды и квот. Смена формата камеры затронула только JSON-профиль/manifest; старые байты v1 и квитанции совпали, новые v17 приняты тем же явно настроенным приёмником. Windows и реальная Corteza не проверены.

Сверка с S0 `85d0317bf0fcf1f1821add9aa1addc0debbfcb2a`: новый доменный sensor/CLI/контракт, общий SQLite storage и transport, тесты и доки. В legacy VideoMonitorScript только вынесены неизменные конструкторы путей. XML и расписания, старые оповещения, Copy/Cleanup/shutdown, облачный маршрут и настройки Corteza не изменены.
