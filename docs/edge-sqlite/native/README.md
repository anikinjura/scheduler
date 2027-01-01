# Native Messaging: test-only contract / Windows NOT RUN

Host: `python -m scheduler_runner.tasks.edge_capture.native_host --config /ABS/test-config.json chrome-extension://<exact-id>/`. The real Edge registration needs an executable launcher fixed to this command/config, forwarding Edge origin/parent-window args and using binary stdin/stdout. The template is not an installer or real executable. Use only a disposable Edge profile, stable unpacked ID, explicit nativeMessaging grant, exact allowed_origins and explicit test DB/agent/point/profile. No browser-origin path/settings are accepted in messages. Keep host and config writable only to the authorized test operator. Do not copy real data or install it on a PVZ.

The test config is JSON with exactly mode=test, origin, db, stateRoot, agent, point, profile. Paths are absolute in a dedicated local root; initialize/migrate explicitly beforehand. See [Microsoft Edge native messaging](https://learn.microsoft.com/en-us/microsoft-edge/extensions/developer-guide/native-messaging). Registration type is stdio and Windows HKCU NativeMessagingHosts manifest; use a sandbox account and remove that one registration after the test. No registry writes done here.

Send one length-prefixed UTF-8 JSON finite packet per process: protocolVersion=1, kind=sendBatch, batch=ingressVersion 1. durable receipt returned only after commit; wrong/truncated frame, unknown reply, timeout and missing host retain pending. No stdout logs; no network, shell execution, or browser access from host. Real Windows executable installation/launch/removal is not accepted: Linux CLI exercised the actual framing and SQLite writer over subprocess stdio.

## S4. Путь зарегистрированного Host для проверки на Windows

Для нового комплекта нужен защищённый каталог установки с host.exe
(исходник host.cs), venv и repo с исходным кодом и docs. Launcher передаёт
исходный origin и один бинарный кадр в native_host --registered. Текущий
пользователь Windows должен совпадать с владельцем одобренной папки.
Ключ HKCU и manifest устанавливаются отдельно. Имя остаётся
`local.scheduler.edge_diagnostics_test` для совместимости с 0.11.2.
В manifest укажите абсолютный путь к host.exe, тип stdio и единственный
точный allowed_origins. Закрепите SHA-256 собранного exe и проверенный путь
в доверенном INI. Защиту ACL каталога, кода, INI и профиля обеспечивает
установка. Этот этап не устанавливает приложение и не изменяет HKCU.

Дополнение к примеру [общего INI](../../camera-agent/RUNTIME-LAB.md)
для зарегистрированной production-установки с новым grant. Ниже условные
значения, включая origin и момент начала локального приёма в UTC.

```ini
[EDGE]
profile=lab-default
origin=chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/
directory=Default
windows_home=C:\Users\Lab
host_path=C:\LabHost\host.exe
host_sha256=<SHA-256 host.exe строчными буквами>
live_since=2026-12-19T00:00:00Z
broker_enabled=false

[CREDENTIAL:edge_capture_diagnostics]
publisher=lab-agent-a.edge_capture_diagnostics
secret_version=1
```

Укажите ENV_MODE=production, Europe/Moscow и утверждённые rev/hash в S1.
Логический profile должен совпадать с edge_binding. directory — фактический
подкаталог браузера. Проверяются системные папки Windows, Local State,
отсутствие других профилей и каталог расширения. Поддерживаются файлы
HOST_STOP и SEND_STOP рядом с host.exe. Перед переносом остановите старую
линию и исключите параллельный доступ к источнику и назначению.

* Для переноса задайте в EDGE параметр previous_root с прежним каталогом
  edge.sqlite. Запустите `python -m scheduler_runner.tasks.edge_capture.manage registered transfer`.
  Существующая БД назначения не заменяется. Сверьте историю перед включением.
  Исходник сохраняется. После новых записей не возвращайтесь к устаревшей копии.
* Только для чистой установки без previous_root и без базы используйте
  `python -m scheduler_runner.tasks.edge_capture.manage registered prepare`.
  Каталог state_root должен существовать. Подготовка выполняет миграции с backup.
* По завершении смены или при следующем входе вызывайте
  `python -m scheduler_runner.runner --user operator --task RegisteredEdgeCatchUp`.
  Обрабатываются только закрытые сутки с локальными live-данными после 00:05 МСК.
  Повтор без изменения сводки не добавляет ревизию. Расписание не создаётся.
* Отправка отделена от catch-up. До согласования сервера оставляйте
  broker_enabled=false. Для одного цикла требуется одновременно разрешение
  send, включённый локальный флаг, отдельный секрет и явное подтверждение
  маршрута в manage registered send. Публикуется только сводка edge.capture.daily.
  При отказе регистрации сохраняются база и очередь.

После восстановления разрешения Native Messaging проверьте разрешения регистрации,
Host и оба переключателя локальной передачи. В меню Edge 0.11.2 нажмите
«Повторить после исправления» для заблокированных пакетов. Проверьте счётчики
буфера и квитанций. Не очищайте данные расширения. Команда
`python -m scheduler_runner.tasks.system.delivery_status --all` автоматически
показывает очередь суточных сводок edge.sqlite из S1 отдельно от буфера браузера.
