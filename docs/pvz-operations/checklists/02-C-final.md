# C после работы

- [x] Сверены транспорт и приёмник; разрешён отдельный маршрут OpeningMonitor; общий store/схема не изменены.
- [x] Linux CLI приёмка: 3 PASS, отдельные процессы, TLS loopback, два ID, две версии, COMMIT без ответа → restart → неизменные байты и квитанция. Cloud queue и Health DB байт-в-байт без изменений. Доступ/таймаут/вчерашний boot/DST правила разделены.
- [x] Production только с подменой Windows/Event Log; отправка блокируется. Нативный Windows/реальная Corteza и боевые пути не проверялись.
- [x] Регрессии: CloudMonitor 3 PASS, старые камеры 75 PASS + 19 subtests с подставным production INI, Sender/Receiver 17 PASS.
- [x] Руководство, трасса и stage2 delta от проверенного Stage1; без stage/commit/push.
