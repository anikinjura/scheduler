# Камеры: явный локальный вход агента

Из корня отдельной копии на Linux. Нужны Python, SQLite и OpenSSL. Ниже только новые синтетические записи **нулевого размера**, не рабочий архив. Обычный runner/расписание не меняется.

```sh
ROOT=$(mktemp -d)
INBOX=$(mktemp -d)
export ROOT INBOX
printf '[DEFAULT]\nPVZ_ID=ПВЗ_01\nENV_MODE=test\n' > "$ROOT/lab.ini"
export PVZ_CONFIG_PATH="$ROOT/lab.ini"
python -m scheduler_runner.tasks.reports.reports_processor \
  --kpi-local --mode single --execution_date 2026-12-20 \
  --kpi-state-root "$ROOT" --kpi-db "$ROOT/agent.sqlite" --kpi-agent-code LAB-agent \
  --kpi-contract "$PWD/docs/kpi-agent/contracts/profile-v1.json" \
  --kpi-fixture "$PWD/scheduler_runner/tasks/reports/tests/fixtures/kpi/legacy-single.json"
python -m scheduler_runner.tasks.cameras.camera_migrate \
  --mode test --agent-code LAB-agent --state-root "$ROOT" \
  --db "$ROOT/agent.sqlite" --backup "$ROOT/v1.sqlite"
python - <<'PY'
from datetime import datetime, timezone
from pathlib import Path
import json, os
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder, xiaomi_path_builder
r = Path(os.environ["ROOT"])
a,b = r/"archives"/"D", r/"archives"/"D2"
now = datetime.now(timezone.utc)
for path in (unv_path_builder(a,"warehouse",now), xiaomi_path_builder(b,"hall",now)):
    path.mkdir(parents=True)
    (path/"fixture").touch()
manifest = dict(mode="test",localPvz="ПВЗ_01",pickupPointCode="LAB-site",agentCode="LAB-agent",
    timezone="+00:00",profileVersion=1,minFiles=1,validityMs=300000,refreshMs=240000,
    roots={"a":str(a),"b":str(b)},cameras=[
    dict(cameraId="unv_local",uid="warehouse",rootKey="a",deviceCode="C-1"),
    dict(cameraId="xiaomi_local",uid="hall",rootKey="b",deviceCode="C-2")])
(r/"camera.json").write_text(json.dumps(manifest),encoding="utf-8")
PY
python -m scheduler_runner.tasks.cameras.camera_agent collect \
  --ini "$ROOT/lab.ini" --manifest "$ROOT/camera.json" --state-root "$ROOT" \
  --db "$ROOT/agent.sqlite" --profile "$PWD/docs/camera-agent/contracts/profile-v1.json"
(umask 077; openssl rand -hex 32 > "$ROOT/camera-token"; \
 openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj '/CN=127.0.0.1' \
   -addext 'subjectAltName=IP:127.0.0.1' -out "$ROOT/camera-cert.pem" -keyout "$ROOT/camera-key.pem")
```

Запустите отдельный терминал (перенесите туда значения `ROOT`, `INBOX`, рабочий каталог тот же). Опция `--lose-ack-once` только для демонстрации:

```sh
python tools/agent-lab/camera_receiver.py --state-root "$INBOX" --inbox "$INBOX/camera.sqlite" \
  --agent-code LAB-agent --point-code LAB-site --device C-1 --device C-2 \
  --token-file "$ROOT/camera-token" --cert "$ROOT/camera-cert.pem" --key "$ROOT/camera-key.pem" \
  --profile "$PWD/docs/camera-agent/contracts/profile-v1.json" \
  --profile "$PWD/docs/camera-agent/contracts/profile-v17.json"
```

В терминале отправителя перенесите напечатанный URL в доверенную конфигурацию (замените значение `URL` на напечатанное):

```sh
export URL='https://127.0.0.1:12345/camera/ingest'
python - <<'PY'
from pathlib import Path
import json, os
r = Path(os.environ["ROOT"])
(r/"route.json").write_text(json.dumps(dict(url=os.environ["URL"],
    tokenFile=str(r/"camera-token"),trustFile=str(r/"camera-cert.pem"))), encoding="utf-8")
PY
python -m scheduler_runner.tasks.cameras.camera_agent send \
  --ini "$ROOT/lab.ini" --manifest "$ROOT/camera.json" --state-root "$ROOT" \
  --db "$ROOT/agent.sqlite" --route "$ROOT/route.json"
```

Это один проход. `cycle` не значит «всё доставлено»: проверьте `acked`, `pending`, `quarantined`. После потери ACK повторите после задержки; можно остановить и снова запустить приёмник с той же inbox, обновив URL в route. Приёмник возвращает прежнюю квитанцию, не добавляет повторную запись. Он не меняет ничего в Corteza. KPI sender по-прежнему требует **свой** `/ingest`; камера допускает только `/camera/ingest`. Не используйте одинаковые рабочие credentials.

Для смены формата используйте [процедуру смены и возврата карты](contracts/README.md#смена-и-возврат-карты). Для восстановления БД см. [проверенную копию и ограничения отката](SQLITE-V2.md#сбой-и-откат).

INI всегда явный, без fallback. Имя локального ПВЗ может быть кириллическим, но его точное сопоставление со стабильным внешним кодом задаёт администратор. В test корни только под `$ROOT/archives/`, сертификат/токен под state-root, путь абсолютный. Manifest и route — доверенные локальные файлы. Часовая зона: фиксированное смещение вроде `+03:00` или IANA (на Windows IANA требует доступной tzdata). Примерные TTL/refresh короткие для стенда; не использовать как эксплуатационные значения для почасового скана. В production явный collect только локально читает собственный назначенный архив и пишет уже подготовленную v2; send запрещён до открытия DB/route/сети. Не выполнять миграцию или пробу на рабочем компьютере. Legacy-алерты, копирование и планировщик не переключаются.

Проверка локальных процессов: `python tools/agent-lab/test_camera_agent.py`. Нативные Windows, рабочие диски и Corteza в тесте не участвовали.
