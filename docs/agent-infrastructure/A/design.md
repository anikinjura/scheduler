# A. Схемы и владение

| Адаптер | Физический фильтр | Поля |
|---|---|---|
| KPI v1 | отдельная SQLite без stream | lease_token, lease_until_ms, retry_at_ms, queued_at_ms, receipt_id, acked_at_ms |
| KPI/Camera/Edge v2+ | stream (CameraStore и Edge _Queue наследуют KPIStore) | те же |
| Health | отдельная проверенная SQLite, один владелец | token, expires, retry, queued, receipt; ACK marker |
| Operations | stream + device | те же, что Health; ACK marker |

Общие примитивы принимают уже проверенную транзакцию, кодовую раскладку и параметры scope. Не создают или меняют схему очереди. Существующий ACK marker пишется вместе с ACK, а не новой транзакцией. Persisted pause проверяется прежде любых выдач и возврата аренды. Локальные правила проверки входных параметров, индексный порядок, stop-on-byte-cap, форма результата и политика retry/no-op остаются прежними. Маршрут, DDL, миграция, авторизация, сбор и retention не входят в A.
