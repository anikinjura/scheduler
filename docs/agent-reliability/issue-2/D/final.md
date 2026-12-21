# D · Итог
- [x] Сверен исходный путь 485754d и оба лабораторных адаптера.
- [x] Теперь подготовка только читает, а после проверки аренды отправляется заранее собранный POST. SQLite, ID, исходные данные и профили не менялись.
- [x] После таймаута GET и открытия SQLite заново обе записи confirmed, по одному POST на ключ. Дополнительно проверены истечение аренды при последнем GET, несовпадение справочника и потерянный ответ после записи.
- [x] Из tools/agent-lab: `python -m unittest -q test_compose_post_boundary test_compose_profiles test_compose_queue_isolation test_receiver test_acceptance_synthetic`: 30/30.
- [ ] Реальные Corteza/Windows не запускались. Исторический uncertain не сбрасывается: нельзя доказать, что POST не выполнялся старым кодом.
