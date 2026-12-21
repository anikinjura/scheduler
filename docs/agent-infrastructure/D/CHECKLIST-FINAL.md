# Итог
- [x] Сверены независимые локальные Git срезы main и b06c3f7, показано отличие файлов от разделов.
- [x] Три подтверждения, B2 read-only reconciliation, R2 отдельной политикой и безопасный runbook без эксплуатационных действий.
- [x] R4: traversal PermissionError больше не выдаёт no_files; при сохранении части копий metadata denial отмечается как partial. Не изменены штатные decisions о failure/exit, уведомлении или shutdown для ранее подавленных ошибок обхода.
- [x] Copy pytest 9 PASS, Copy/Shutdown/R4 lab 12 PASS, diff --check; синтетический production INI с mock-эффектами.
- [ ] Native Windows, реальные файловые системы, реальная Corteza и серверная уникальность не испытаны.
