# CloudMonitor read/list, локальный полигон

Новый ручной вход не вызывает старый CloudMonitorScript и ничего не меняет в его расписании, логике TEMP write-test, JSON или уведомлениях. CloudArchiveListable — возможность открыть и перечислить каталог (даже пустой), не гарантия записи/удаления и не свежесть камер. Отдельный поток `cloud_archive_status`. Причины: accessible/true; missing либо not_directory/false; permission, io_error, timeout/null. Восстановление — новый положительный факт после изменения причины/значения. Первый факт, переход и heartbeat создают очередь; одинаковый до heartbeat нет. Тестовый профиль 2 переименовывает поле, не меняя смысл. Это draft-контракт, не установленная интеграция Corteza.

## Команды (Linux, из корня проекта)

```sh
ROOT=$(mktemp -d)
INBOX=$(mktemp -d)
mkdir -p "$ROOT/archives/O"
cat > "$ROOT/cloud.ini" <<EOF_INI
[DEFAULT]
ENV_MODE=test
PVZ_ID=Тестовый_ПВЗ
[CLOUD_ARCHIVE]
agent=LAB-A
point=LAB-P
device=LAB-CLOUD
archive=$ROOT/archives/O
heartbeat_ms=3600000
profile_version=1
EOF_INI
python -m scheduler_runner.tasks.cameras.cloud_agent collect \
  --ini "$ROOT/cloud.ini" --state-root "$ROOT" --db "$ROOT/operations.sqlite" \
  --profile "$PWD/docs/pvz-operations/profiles/cloud-v1.json"
rmdir "$ROOT/archives/O"  # только созданная пустая фикстура
# повтор collect: missing; с --test-timeout: timeout; mkdir и повтор: accessible
(umask 077; openssl rand -hex 32 > "$ROOT/token";
 openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj '/CN=127.0.0.1' \
   -addext 'subjectAltName=IP:127.0.0.1' -out "$INBOX/cert.pem" -keyout "$INBOX/key.pem";
 cp "$ROOT/token" "$INBOX/token"; cp "$INBOX/cert.pem" "$ROOT/trust.pem")
```

В отдельном терминале с тем же `INBOX`, рабочий каталог прежний:

```sh
python tools/agent-lab/operations_receiver.py --root "$INBOX" --db "$INBOX/received.sqlite" \
  --cert "$INBOX/cert.pem" --key "$INBOX/key.pem" --token-file "$INBOX/token" \
  --stream cloud_archive_status --agent LAB-A --point LAB-P --device LAB-CLOUD \
  --profile "$PWD/docs/pvz-operations/profiles/cloud-v1.json" \
  --profile "$PWD/docs/pvz-operations/profiles/cloud-v2.json"
```

Скопируйте напечатанный точный URL в `URL`. Один проход:

```sh
python -m scheduler_runner.tasks.cameras.cloud_agent send \
  --ini "$ROOT/cloud.ini" --state-root "$ROOT" --db "$ROOT/operations.sqlite" \
  --url "$URL" --token-file "$ROOT/token" --trust-file "$ROOT/trust.pem"
```

Опция приёмника `--lose-ack-once` только для теста: после COMMIT закрывает соединение. Перезапустите тот же inbox и повторите после retry, подставив новый URL. ACK подтверждает только долговечный синтетический inbox. При смене профиля сначала разрешите в приёмнике обе версии, потом укажите `profile_version=2` и новый файл для collect. Прошлые сообщения не переупаковываются. Отправитель не читает активный профиль.

Production: отдельные явные INI и физическая локальная SQLite, только ручной collect, не `--test-timeout`. Открытие папки на смонтированном сетевом диске может обращаться к этому хранилищу через ОС, но новый вход не посылает HTTP, уведомления и не пишет в архив. Собственные CLI-логи не содержат путей/сырых исключений. Send из production запрещён до сети и секретов. Стенд не проверяет реальный O:, нативную Windows, развёртывание или работу Corteza.

Автотест: `python tools/agent-lab/test_cloud_agent.py` (включает настоящий loopback TLS и изолированные production-подмены).
