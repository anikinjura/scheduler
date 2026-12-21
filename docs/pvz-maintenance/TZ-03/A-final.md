# Приёмка 03-A
- [x] Сверены фактические SQL: operations v1, health v1, KPI v1–5, камера v2–5, Edge v4–5.
- [x] Реализован офлайн preview, токены и payload не читаются SQL. Деление waiting/empty/missing/unavailable/unknown не подменяет ошибку нулём.
- [x] Четыре изолированных теста прошли: схемы/срезы, прежние ACK без даты, отсутствие/sidecar-отказ, изменение метаданных снимка, обе карты. Offline схема намеренно не открывает active WAL.
