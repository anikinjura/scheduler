# A: итог
- [x] Сверено: legacy создаёт/flush/удаляет временный файл, новый read/list этого не делает.
- [x] Новый контракт cloudArchiveListable, v1/v2, строгая привязка code/reason/value, без пути и сырых ошибок.
- [x] Проверены accessible/missing/timeout/recovery стендом, not_directory/permission отдельными тестами.
- [ ] Не проверены реальные Windows и O:; read/list не доказывает writable.
