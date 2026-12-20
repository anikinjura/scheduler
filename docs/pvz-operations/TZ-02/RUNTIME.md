# Утренние признаки: локальный запуск

`opening_agent` не рассчитывает время открытия, начало смены или присутствие сотрудника. Он публикует три раздельных технических свидетельства: последняя известная загрузка Windows из локальной Health DB, последнее подтверждённое пробуждение в локальный день, самый ранний подходящий файл в ограниченном окне. Отсутствие одного сигнала не подменяется другим. Не трогает старый OpeningMonitorScript, Telegram, PowerShell-опрос boot, расписание, копирование и очистку файлов.

- **Boot:** отдельное время проверки Health и фактическое время загрузки. Допускается свежая вчерашняя проверка, если возраст не больше `health_max_age_ms` (макс. 48 ч). Вчерашняя загрузка не переименовывается в сегодняшнюю. Чужая база/привязка отклоняется; устаревшая проверка даёт `stale`, занятая/незавершённая — `timeout`, отсутствие — `unknown`.
- **Wake:** ищется последний подтверждённый Windows `Microsoft-Windows-Power-Troubleshooter` с ID 1 за локальный день. Тот же номер другого провайдера не доказательство. Нет записей, нет доступа и таймаут различимы; null не означает, что ПК не пробуждался.
- **Архив:** только реальный файл в прямых часовых корзинах UNV/Xiaomi. Используются имя файла и метаданные mtime, содержимое не открывается. UNV трактуется в явно настроенной зоне; Xiaomi epoch — абсолютное UTC, затем сравнение по местному дню. Неоднозначные локальные имена при переходе DST не принимаются; окно [начало, конец), в рамках одного дня. Если корень отказал, данные неполны; пустое окно считается `missing` только после конца. Время/диск не предполагаются известными от часов системы. Таймаут может оставить короткоживущий read-only worker; его поздний результат не записывается.

## Явный тест

Из корня проекта `python tools/agent-lab/test_opening_agent.py` (нужен OpenSSL). Проверяются разные процессы, реальные файлы и SQLite, настоящий HTTPS IPv4 loopback; первые байты и та же квитанция после потери HTTPS-ответа; камера/Health/QC не заменяют факт смены. [Трасса](evidence/loopback.json) содержит только искусственные данные.

Для ручного входа в отдельной временной папке `ROOT` создайте этот INI, реальные пустые файлы в синтетических архивах и подготовьте Health DB режимом test с тем же PVZ/agent/point, но отдельным кодом host. Обе архивные папки должны быть под `ROOT/archives`; замените пути на свои абсолютные. Wake-fixture (необязательная) — массив `{"provider":"Microsoft-Windows-Power-Troubleshooter","id":1,"at":"2026-01-03T08:30:00+03:00"}` с актуальной тестовой датой. Без фикстуры состояние wake — `unknown`.

```ini
[DEFAULT]
PVZ_ID=TRAINING_01
ENV_MODE=test
[OPENING]
agent=lab-agent
point=lab-point
device=lab-opening
health_db=/tmp/your-run/health.sqlite
health_host=lab-host
health_max_age_ms=129600000
unv_root=/tmp/your-run/archives/unv
unv_uid=synthetic-unv
xiaomi_root=/tmp/your-run/archives/xiaomi
xiaomi_uid=synthetic-xiaomi
timezone=+03:00
window_start=08:00
window_end=10:00
heartbeat_ms=86400000
profile_version=1
```
```sh
python -m scheduler_runner.tasks.cameras.opening_agent collect --ini "$ROOT/pvz.ini" --state-root "$ROOT" \
  --db "$ROOT/operations.sqlite" --profile "$PWD/docs/pvz-operations/profiles/opening-v1.json" \
  --wake-fixture "$ROOT/wake.json"
```

TLS-команды используют [приёмник общего полигона](../RUNTIME.md) с `--stream opening_evidence --device lab-opening` и явными картами `opening-v1.json`, `opening-v2.json`. Отправитель: `python -m scheduler_runner.tasks.cameras.opening_agent send --ini "$ROOT/pvz.ini" --state-root "$ROOT" --db "$ROOT/operations.sqlite" --url "$URL" --token-file "$ROOT/token" --trust-file "$ROOT/cert.pem"`. URL выдаёт приёмник; единственный маршрут `/operations/opening/ingest`. Включить обе карты на приёмнике, затем изменить `profile_version` и файл в новом сборе. Старые pending удерживают прежние байты и версию; не править уже связанную карту. Квитанция подтверждает запись в отдельный test inbox, не Corteza. Общий operations.sqlite обслуживает потоки раздельно.

## Production и откат

Только вручную на Windows, с действительным локальным INI, разрешённым read-only архивом, явно заданной зоной и соответствующим Health DB. Не использовать `--wake-fixture`; выполняется только чтение Event Log с точным фильтром и локальная запись в OperationsStore. Send отклоняется до сети. Ничего не добавляется в задачи Windows. Откат — не вызывать новые команды и сохранить operations.sqlite с его pending; не сбрасывать общую очередь. Нативный Windows, боевое внедрение и Corteza не испытаны.
