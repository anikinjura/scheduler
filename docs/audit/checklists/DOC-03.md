# DOC-03 checklist, before audit and editing
- [ ] Read DOC-03 scope and inventory each named file.
- [ ] Verify runtime behavior from frozen source; compare configs, mode and qualification.
- [ ] Correct active documentation in a repo-relative overlay only; preserve history.
- [ ] Check factual claims and local links, then verify no code changes.
- [ ] Report registry classifications and evidence per file.

## Сверено
- [x] Срез f806306b57fd583ec0030464bc17faa2dcdc4d18, DOC‑03 и четыре repo-relative статьи.
- [x] Проверены все task-конфиги, runner и timing, разделение штатного/тестового выхода, updater и PowerShell.
- [x] История сохранена; у плана и backlog добавлена актуальная рамка, литеральные учётные данные удалены из выдаваемых копий.
- [x] Действующие относительные ссылки проверены по срезу и overlay, только .md.
- [x] `test_collectors.py` из среза посредством документированной команды: PASS.
- [ ] Реальные диски, нативные Windows/Edge, рабочие Sheets/VK и развёртывание: не проверялись.
