# Edge Shift → SQLite → HTTPS: локальный стенд

Ветки-основания: агент `b9f0e4377d5492c703ff2fd888d09b23b5fc2f26`, расширение `346f1d5fb85fbb6fc7257d29396d58e009d0c02d`. Только синтетика и явный режим test. GitHub не публиковался, рабочих БД/Windows/ПВЗ/Ozon/Corteza здесь нет. Снимки не подтверждают выдачи. JSON v11 выгрузки не является очередью; суммы и расчёт оборота не реализованы.

## Подготовка и запуск

Из корня checkout, в новом локальном каталоге вне репозитория:

```bash
export LAB="$(mktemp -d)"
export DB="$LAB/agent.sqlite"
export PYTHONDONTWRITEBYTECODE=1
python - <<'PY'
from pathlib import Path
import os
from scheduler_runner.tasks.reports.kpi_contract import load_profile
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore,migrate_camera_schema
root=Path(os.environ["LAB"])
agent=KPIStore(root/"agent.sqlite",state_root=root,mode="test",agent_code="edge-lab",
              profile=load_profile("docs/kpi-agent/contracts/profile-v1.json"))
migrate_camera_schema(agent,root/"v1.sqlite")
PY
opts=(--mode test --db "$DB" --state-root "$LAB" --agent edge-lab --point pvz-lab --profile test-profile)
python -m scheduler_runner.tasks.edge_capture.manage "${opts[@]}" migrate --backup "$LAB/v2.sqlite"
python -m scheduler_runner.tasks.edge_capture.manage "${opts[@]}" migrate-v4 --backup "$LAB/v3.sqlite"
python -m scheduler_runner.tasks.edge_capture.check_export --agent edge-lab --point pvz-lab --profile test-profile docs/edge-sqlite/fixtures/v11-daily.json
python -m scheduler_runner.tasks.edge_capture.manage "${opts[@]}" apply docs/edge-sqlite/fixtures/v11-daily.json
```

Команда apply читает один явно указанный файл и фиксирует порции. v10 с неизвестной полнотой и v11 с полной/частичной информацией под тем же key не перезаписывают друг друга: сначала отразится конфликт. У них одинаковый локальный ключ, но разные канонические данные. Никакого автоимпорта папки загрузок. Если ручной apply остановлен конфликтом, прежние завершённые сегменты остаются, спорный сегмент откатан.

Транспортный маршрут требует подтверждённого live входа. Пример его воспроизведения с временной БД, профилями v1/v17, настоящими процессами stdio и HTTPS:

```bash
PYTHONPATH="$PWD" python tools/agent-lab/test_edge_full_chain.py
```

Сценарий использует Node и OpenSSL, управляет временным TLS-сервером и закрывает процесс после выполнения. Это не Chromium/Windows: локальный образ браузера хранит только синтетические записи и реализует Chrome storage API в Node. Для отдельной установки/снятия тестовой регистрации см. [host template](native/README.md); Windows launcher и регистрация не приняты. Транспорт не включается сам по себе: необязательное разрешение nativeMessaging и отдельная кнопка тестового режима. Пауза capture не отменяет уже принятый pending; отключение тестового режима приостанавливает попытки.

После реального тестового live входа (или обработанной синтетики) сборка, просмотр формы, пропущенные дни и доставка:

```bash
python -m scheduler_runner.tasks.edge_capture.delivery "${opts[@]}" preview --day 2026-12-19 --source orders --map docs/edge-sqlite/fixtures/profile-v1.json
python -m scheduler_runner.tasks.edge_capture.delivery "${opts[@]}" build --day 2026-12-19 --source orders --map docs/edge-sqlite/fixtures/profile-v1.json
python -m scheduler_runner.tasks.edge_capture.delivery "${opts[@]}" catch-up --map docs/edge-sqlite/fixtures/profile-v17.json
# Start the dedicated synthetic receiver in another process first.
PYTHONPATH="$PWD" python tools/agent-lab/edge_receiver.py --mode test --state-root "$RX" --inbox "$RX/inbox.sqlite" --agent edge-lab --point pvz-lab \
  --profile docs/edge-sqlite/fixtures/profile-v1.json --profile docs/edge-sqlite/fixtures/profile-v17.json \
  --cert "$CERT" --key "$KEY" --token-file "$TOKEN"
python -m scheduler_runner.tasks.edge_capture.delivery "${opts[@]}" send --url "$LOCAL_EDGE_URL" --token-file "$TOKEN" --trust-file "$CERT"
```

`RX` — новый существующий отдельный каталог; `CERT/KEY` — временный TLS с SAN IP 127.0.0.1 и `TOKEN` — локальный ASCII токен стенда. URL из стартового сообщения приёмника строго непроксируемый `https://127.0.0.1:<port>/edge/ingest`; сертификат проверяется. Источник orders/full-info и границы дня фиксированы в Europe/Moscow (UTC+3), по умолчанию ожидаем 300 секунд после закрытия. Нет данных — no_evidence, доказательство без локальной квитанции capture — unknown/null, имеющиеся квитанции — partial, не доказательство полного покрытия. Архив v10/v11 не делает live. Нельзя автоматически считать live историю v3, поскольку в старых таблицах не было происхождения на отдельной строке; исторические строки сохраняются.

## Где находится подтверждение

1. **Браузер**: локальный журнал и pending spool; Chrome storage quota/overflow видны отдельно. Ручная очистка журнала не убирает pending. При blocked проверить host, конфигурацию и конфликты; после исправления нажать «Повторить после исправления» (не перезаписывать пакет вручную). Отсутствие host/таймаут означает повтор и сохранение ID. Гарантия доставки начинается с принятой устойчивой записи, не с события страницы.
2. **SQLite агента**: Native Messaging receipt существует только после COMMIT. При потере ACK тот же пакет возвращает ту же квитанцию. Retention квитанций не автоматизирован: при квоте стенд явно отказывает или ждёт; очистка без согласованного горизонта не допускается. Отдельно проверяйте очереди камеры/KPI.
3. **HTTPS inbox**: Sender подтверждает только сопоставленную durable квитанцию, а не HTTP 200. Неизвестный ответ, таймаут и 429/5xx оставляют сообщение для повтора; ручное изменение lease/receipt запрещено. Поток имеет только диагностику качества, без локальных идентификаторов клиентов/заказов, цен и сырых ответов.
4. **Corteza**: в стенде отсутствует. Ни один локальный статус не подтверждает её Workflow.

## Смена формы и откат

Скопируйте рабочий JSON map, увеличьте schemaVersion, переименуйте/сгруппируйте только известные поля в payload, прогоните preview/fixture и сначала разрешите обе версии приёмнику. Следующий *изменившийся* факт может использовать новую версию. Preview не ставит запись, профиль сам не повышает ревизию, предыдущая очередь не меняет байты или IDs. Откат выбора влияет только на будущие записи.

Остановите процессы на выделенной копии перед миграцией. Не копируйте один main-файл живого WAL; мигратор делает SQLite backup и проверяет восстановление. До старта v3/v4 трафика используйте проверенный резервный снимок. После новых сохранений или квитанций заморозьте запись, сохраните текущую БД и проведите сверку полученных ID; предпочтителен исправляющий переход вперёд. Автоматического downgrade нет. Для реального пилота отдельно согласуются стабильный ID и подпись установки, Windows deployment/permissions, эксплуатационные лимиты и сроки хранения, структура согласованного API Corteza.


### Восстановление смешанной суточной выгрузки 0.11.0 (Issue #4)

Отдельный флаг `--recover-mixed-v11` разрешает ровно известную аномалию: суточный
v11 с датой Europe/Moscow, без верхнеуровневых метаданных сборки, с `_captureBuild`
равным `0.11.0` только у обычных диагностических событий. Остальные проверки
строгие. Исходный файл не изменяется; метка отбрасывается только в памяти при
нормализации. Неизвестная версия снимка/квитанции не восстанавливается из даты
или имени файла. Новые корректные v11 и старые чистые файлы импортируются без флага.

```bash
python -m scheduler_runner.tasks.edge_capture.check_export --agent edge-lab --point pvz-lab --profile test-profile --recover-mixed-v11 /path/to/selected.json
python -m scheduler_runner.tasks.edge_capture.price_import --agent edge-lab --point pvz-lab --profile test-profile check --recover-mixed-v11 /path/to/selected.json
```

Для записи в уже подготовленную *тестовую* SQLite этот же флаг предусмотрен в
`manage ... apply --recover-mixed-v11 FILE` и `price_import ... apply --recover-mixed-v11
--mode test --db ... --state-root ... FILE`. Перед записью проверьте dry-run и
принадлежность SQLite; повторный импорт тех же байтов идемпотентен. Не публикуйте
файл, значения цен, идентификаторы или неизолированную базу. [Отчёт](../edge-issue4/RESULTS.md).
