# CleanupScript: явный отчёт о попытке

Состояния: `no_candidates`, `cleaned`, `archive_missing`, `archive_inaccessible`, `archive_timeout`, `partial`, `cleanup_error`. UUID запуска равен ID сообщения. Повтор доставки не запускает очистку. Квитанция относится к синтетическому inbox, не Corteza. Штатные расписание, пороги, порядок удаления, уведомления и exit неизменны. В частности, ошибка отдельного файла может дать телеметрию `partial`, но по прежнему правилу не менять штатный exit. Ручной стенд для `partial` возвращает 1.

Локальные skippedFiles — файлы не старше порога, skippedDirectories — непустые папки во время прохода за пустыми. По сетевому сценарию с датированными папками обе файловые величины null: удалённая папка не означает «один удалённый файл». skippedDirectories — только распознанные папки с датой, срок хранения которых не истёк. remainingOldDirectories включает неуспешные удаления и отложенные по бюджету, не складывайте его с errors как независимые события. При ошибках/бюджете `countsComplete=false`; нулевые счётчики при невозможности проверить источник — отсутствующие наблюдённые операции, не доказанное отсутствие кандидатов.

Из корня отдельной копии на Linux. Все данные стенда синтетические и создаются самим CLI в новом приватном подкаталоге:
```sh
ROOT=$(mktemp -d)
INBOX=$(mktemp -d)
cat > "$ROOT/cleanup.ini" <<'INI'
[DEFAULT]
ENV_MODE=test
PVZ_ID=Тестовый_ПВЗ
[CLEANUP_RESULT]
agent=LAB-A
point=LAB-P
device=LAB-CLEANUP
profile_version=1
INI
python -m scheduler_runner.tasks.cameras.cleanup_agent collect-test \
  --ini "$ROOT/cleanup.ini" --state-root "$ROOT" --db "$ROOT/operations.sqlite" \
  --scenario local --fixture old --profile "$PWD/docs/pvz-maintenance/profiles/cleanup-v1.json"
(umask 077; openssl rand -hex 32 > "$ROOT/token";
 openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj '/CN=127.0.0.1' \
   -addext 'subjectAltName=IP:127.0.0.1' -out "$INBOX/cert.pem" -keyout "$INBOX/key.pem";
 cp "$ROOT/token" "$INBOX/token"; cp "$INBOX/cert.pem" "$ROOT/trust.pem")
```

В другом терминале из того же каталога установите `INBOX` и запустите:
```sh
python tools/agent-lab/operations_receiver.py --root "$INBOX" --db "$INBOX/received.sqlite" \
  --cert "$INBOX/cert.pem" --key "$INBOX/key.pem" --token-file "$INBOX/token" \
  --stream cleanup_result --agent LAB-A --point LAB-P --device LAB-CLEANUP \
  --profile "$PWD/docs/pvz-maintenance/profiles/cleanup-v1.json" \
  --profile "$PWD/docs/pvz-maintenance/profiles/cleanup-v2.json"
```

Установите `URL` в значение адреса, напечатанного имитатором, и выполните один проход:
```sh
python -m scheduler_runner.tasks.cameras.cleanup_agent send \
  --ini "$ROOT/cleanup.ini" --state-root "$ROOT" --db "$ROOT/operations.sqlite" \
  --url "$URL" --token-file "$ROOT/token" --trust-file "$ROOT/trust.pem"
```

Имитатор с `--lose-ack-once` прерывает ответ после COMMIT. После задержки и при необходимости перезапуска отправьте снова, не повторяйте collect. Для смены формата сначала разрешите v2 у приёмника; затем смените `profile_version=2` в INI и используйте v2 при создании следующего события. Ни одно pending не переписывается.

**Не запускать на рабочем компьютере для пробы.** Явный production-вход `cleanup-production --scenario local|network` требует тот же INI, что использует приложение, Windows fixed drive для телеметрии, валидную привязку SQLite и физически раздельные архив/выход. Бюджет проверки overlap 3 секунды; при недоступном архиве preflight отказывает, не начинает удаление. Если проверка пройдена, этот **явно включённый** путь выполняет существующую очистку (фактическое удаление!), не dry-run. Нет параметров пользовательского пути или порога удаления. Send запрещён до сети и секретов. Если локально не сохранилась телеметрия после завершения legacy, предупреждение не меняет legacy exit; повторно запускать удаление ради телеметрии не следует. Обрыв процесса до callback не создаёт итог.

Тест: `python tools/agent-lab/test_cleanup_agent.py` с OpenSSL. Production и нативный Windows/реальный архив не запускались.
