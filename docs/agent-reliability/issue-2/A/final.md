# A · После работы
- [x] Сверены lease, lookup и readback в 32588ad.
- [x] Добавлен SQLite-дедлайн повторного чтения; смена статуса происходит в одной записи с освобождением аренды. Второй POST не допускается после неопределённого первого.
- [x] Проверены permanent mismatch → uncertain, второй факт → confirmed, продолжение после перезапуска, граница таймера и медленный worker, токен просроченной попытки и запрет отложить чтение после начала POST.
- [x] Из каталога tools/agent-lab: `python -m unittest -q test_compose_queue_isolation test_receiver test_acceptance_synthetic` — 20/20.
- [ ] Реальные Corteza и Windows не проверялись.
