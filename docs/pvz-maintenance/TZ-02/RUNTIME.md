# UpdaterScript: результат одной попытки

Пилот передаёт не предполагаемую версию ветки, а наблюдаемый **HEAD до и после**, отдельно от remote commit, который вернул штатный запрос. OID отсутствует или не подтверждён — null. В wire нет ветки/ref, URL, пути, stderr и текста логов. Ничего не меняется в штатном расписании (слоты 09:10/18:10), выборе ветки, порядке Git-команд или правилах доверия. Исправлена обработка двух прежних исключений без stderr.

- `updated`: штатный pull успешен, before и after различаются и after равен доступному remote на момент проверки.
- `unchanged`: HEAD до/после и remote совпадают. Сравнение штатного local ref с remote само по себе не доказательство.
- `update_available`: dry-run, текущий HEAD не изменился, доступный remote отличается.
- `head_unverified` / `head_not_at_target` / `head_moved_unexpectedly`: успех команды не доказывает обновление до наблюдённой версии.
- Ошибки bounded: `origin_failed`, `repository_missing`, `commit_unavailable`, `pull_failed`, `operation_error`. Если уже зафиксирован безопасный факт, ошибка публикации не запускает updater повторно.

## Синтетическая приёмка

Из корня `python tools/agent-lab/test_update_agent.py` (нужен OpenSSL). Нет Git/subprocess внутри test collect, legacy dry-run запрещён в этом входе, нет настоящего pull/exec. TLS-приёмник и отправитель отдельными процессами через IPv4 loopback; потеря ACK после COMMIT не повторяет Git и возвращает ту же квитанцию после рестарта. [Обезличенный вывод](evidence/loopback.json).

Для ручного test используйте отдельную временную папку, INI строго `ENV_MODE=test`, `PVZ_ID` условный, секция ниже (замените placeholder абсолютными путями). Фикстура JSON содержит `runId` (uuid4), `observedAt` (UTC с миллисекундами), `dryRun`, `headBefore`, `headAfter`, `remoteCommit` и `phase` (например, `dry_check`). Пример собран в тесте.

```sh
python -m scheduler_runner.tasks.system.update_agent collect-test --ini "$ROOT/pvz.ini" --state-root "$ROOT" \
  --db "$ROOT/operations.sqlite" --profile "$PWD/docs/pvz-maintenance/profiles/update-v1.json" --fixture "$ROOT/result.json"
```

TLS-команды соответствуют [общему руководству](../RUNTIME.md): у приёмника `--stream update_result --device lab-update`, обе карты updater, собственный inbox. URL должен быть exact localhost IPv4 вида `https://127.0.0.1:<port>/operations/update/ingest`; никакой внешней сети. Отправитель — тот же модуль `update_agent send`, с `--ini --state-root --db --url --token-file --trust-file`. Сначала включите обе карты у приёмника, затем переключите `profile_version` и `--profile` при новом сборе. Старый UUID и байты сохраняются. Повтор той же операции с тем же UUID (синтетический импорт) не создаёт строку; другая нагрузка с тем же UUID отклоняется. Production UUID создаётся один раз только на вызов операции. Доставка считывает готовый outbox и не вызывает updater.

## Явная Windows-обёртка

Не подменять расписание. Только после отдельного согласования фактического updater:

```ini
[UPDATE_RESULT]
agent=lab-agent
point=lab-point
device=lab-update
profile_version=1
```

Добавьте секцию к проверенному штатному INI с production/PVZ_ID. Для реального запуска вместо этих учебных кодов нужны утверждённые значения площадки. Абсолютный существующий state root на локальном фиксированном диске вне checkout, доступный только служебной учётной записи; путь INI должен совпасть со штатным. Из корня проверенного установленного checkout:

```powershell
python -m scheduler_runner.tasks.system.update_agent update-production --ini C:\tools\pvz_config.ini --state-root C:\tools\operations-pilot --db C:\tools\operations-pilot\operations.sqlite --profile "$PWD\docs\pvz-maintenance\profiles\update-v1.json"
```

Этот вход действительно вызывает штатный updater. **Даже если явно добавить `--dry-run`, штатный код может менять origin/safe.directory до проверки; это не read-only упражнение.** Новый клиент режима test вообще не импортирует UpdaterScript. В production после успешного pull сначала пытается сохранить факт, потом штатный код проверяет условие перезапуска; telemetry failure не подменяет код выхода или работу Git. Обёртка передаёт путь штатного модуля для сравнения mtime, чтобы собственное отличное имя файла не вызывало ложный перезапуск. Production send заблокирован до сети. Нативный Windows/реальные Git операции/Corteza не испытывались.

Откат пилота — перестать вызывать новое ручное действие и сохранить operations.sqlite вместе с очередями. Не откатывать checkout или Git доверие ради возврата формата. Штатный клиент обновлений остаётся действующим отдельно.
