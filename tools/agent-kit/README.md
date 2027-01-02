# Scheduler S6a · подготовка Windows x64

Комплект содержит только целевые операции агента из одного Git-коммита.
Не распаковывайте его поверх штатного Scheduler. Не меняйте существующие
Operator, KPI, O:, CloudMonitor, очистку, SSH и shutdown. В комплекте нет
данных конкретного ПВЗ, регистраций, ключей, паролей или рабочих баз.

## Сборка

В чистой копии нужного коммита из корня Git выполните команды ниже.
Для сборки нужны Python 3.11+, Git, pip и curl. Повторная сборка требует
нового имени выходного файла. В ZIP фиксируются COMMIT, SHA256SUMS,
зависимости Windows и исходник Native Host.

```bash
mkdir -p ../kit-cache
python3 -m pip download --only-binary=:all: --platform win_amd64 --python-version 313 --implementation cp --abi abi3 --no-deps --require-hashes -r tools/agent-kit/requirements.lock -d ../kit-cache
curl -fSL https://downloads.rclone.org/v1.76.1/rclone-v1.76.1-windows-amd64.zip -o ../kit-cache/rclone-v1.76.1-windows-amd64.zip
python3 tools/agent-kit/build.py ../kit-cache ../Scheduler.zip
```

Сверьте SHA-256 по независимому каналу. Сборка не доверяет заменённым
колёсам или ZIP rclone. Контрольная сумма сама по себе не подтверждает автора.

## Размещение и единственный INI

Нужны CPython 3.13 x64, Windows PowerShell 5.1 и csc.exe из .NET Framework 4.
Извлеките проверенный комплект в отдельный локальный каталог версии, например
`C:\tools\agent-release`. Используйте приватный ACL без широких наследуемых
разрешений. Владельцем и получателями доступа могут быть целевой пользователь,
SYSTEM и администраторы. Защитите также родительский каталог. Отдельно
разместите INI, подписанный или полученный доверенным способом registration.json,
state_root и внешний rclone.conf. Оператору нужны чтение конфигурации,
запись в state_root, папки установки и создание lock рядом с rclone.conf.
Не выдавайте ему административных прав. Не меняйте ACL действующих установок.

Запускайте под будущим пользователем заданий. Используйте один абсолютный
путь INI во всех действиях. Этот путь фиксируется при сборке host.exe.

```powershell
Set-Location C:\tools\agent-release
$ini = 'C:\tools\pvz_config.ini'
$env:PVZ_CONFIG_PATH = $ini
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\Install.ps1 -Action Build -Ini $ini
```

Build создаёт STOP, локальное venv из проверенных wheels, host.exe и выводит
его SHA-256. При другом пути INI используйте новый каталог версии.
В существующем INI UTF-8 без BOM сохраните точный локальный PVZ_ID и ENV_MODE.
Пример структуры с условными значениями ниже. Не переносите идентичность
между точками. Внешние коды, окно действия, revision, полномочия, publisher
и версии секретов берите из согласованной регистрации. Доверенный pin
выдаётся отдельно. Не назначайте привязку старой SQLite по догадке.

```ini
[DEFAULT]
PVZ_ID=Точка-001
ENV_MODE=production
AGENT_CODE=lab-agent-a
[AGENT]
enabled=true
installation_id=inst-lab-a-0001
registration_id=reg-lab-a-0001
point=LAB-001
vhost=pvz-test
port=15683
timezone=Europe/Moscow
state_root=C:\agent-data\state
camera_db=camera.sqlite
profile=C:\agent-data\registration.json
revision=1
sha256=<pin>
[CAMERA_ROOTS]
a=D:\camera
[CAMERA:unv1]
device=lab001-unv-001
source=local_archive
uid=unit
root=a
[HEALTH]
device=lab001-pc
[CREDENTIAL:technical_state]
publisher=lab-agent-a.camera.recording
secret_version=1
[CREDENTIAL:windows_health]
publisher=lab-agent-a.windows_health
secret_version=1
[EDGE]
profile=lab-default
origin=chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/
directory=Default
windows_home=C:\Users\Operator
host_path=C:\tools\agent-release\host.exe
host_sha256=<вывод Build>
live_since=2026-12-19T00:00:00Z
broker_enabled=false
[CREDENTIAL:edge_capture_diagnostics]
publisher=lab-agent-a.edge_capture_diagnostics
secret_version=1
[WEBDAV_COPY]
enabled=false
mode=shadow
source=D:\camera
config=C:\agent-data\secrets\rclone.conf
rclone=C:\tools\agent-release\bin\rclone.exe
destination=mail:shadow/LAB-001
kib_per_second=512
timeout_seconds=1800
days=3
min_age_seconds=120
```

Добавляйте отдельные CAMERA:unv… или CAMERA:xiaomi… для всех назначений.
Создайте приватный state_root заранее. Для разрешённой отправки камер и
Health нужны файлы `<publisher>-v<secret_version>.secret` непосредственно
в state_root. Никогда не передавайте пароль в командной строке.
Для профиля без Edge исключите обе секции Edge и его grant. Для Edge требуется
production, один профиль браузера и фактический ID установленного расширения
0.11.2. Не меняйте test на production ради диагностики. Старый HKCU Host
не замещается. При смене Host сначала сохраните его регистрацию и остановите
приём. До отдельного разрешения не регистрируйте новый Host.

## Офлайн-подготовка

Все писатели и отправители на источнике и назначении должны быть остановлены.
Перед созданием первой копии установщик проверяет все исходные очереди.
При копировании он повторяет проверку под блокировкой каждой базы. Любая
строка leased останавливает перенос, даже если срок аренды истёк. Завершите
обработку штатным отправителем. Установщик не сбрасывает lease.
Выберите **одно** действие. Для первой
регистрации Edge только с отдельным разрешением добавьте `-RegisterHost`.
Без ключа при настроенном Edge установка остановится. Регистрация привязана
к HKCU текущего пользователя и одному origin. STOP блокирует запуск Host.

```powershell
# Только новая точка с пустым каталогом данных
.\Install.ps1 -Action Fresh -Ini $ini
# Либо перенос существующих camera.sqlite v2 и health.sqlite v1
.\Install.ps1 -Action Copy -Ini $ini -Previous C:\old-agent\state
# Повторная офлайн-проверка существующего комплекта
.\Install.ps1 -Action Check -Ini $ini
```

Для Copy укажите также `previous_root` в EDGE с прежней папкой edge.sqlite v5.
Копирование проверяет содержимое таблиц и привязки. К исходнику применяется
штатная блокировка SQLite. При повторном запуске существующие три базы
имеют приоритет. Неполный комплект, пропавшая привязка, несовпадение ID
или версии требуют разбирательства. Не удаляйте базы, WAL, SHM и backups.
Для более старых версий сначала согласуйте штатную миграцию на копии.

Один вызов для чтения очередей и итога WebDAV

```powershell
Push-Location .\repo
..\venv\Scripts\python.exe -B -m scheduler_runner.tasks.system.delivery_status --all
Pop-Location
```

WebDAV хранит только последний краткий результат в state_root/webdav-last.json.
Отображаются время UTC, причина, copied, skipped_by_size, объём и число
файлов старше окна. Совпадение размеров не доказывает совпадение байтов.
При destination_conflict после прерывания проверьте файл вручную.
Не удаляйте локальный архив по результату complete.

## Задания, переключение и откат

Установка формирует отключённые XML в tasks для текущего SID. Для камер
и Health разрешения collect и send учитываются отдельно. Edge catch-up требует
collect, WebDAV требует enabled=true и mode=shadow. Повторная подготовка
убирает устаревшие XML комплекта только из tasks. Зарегистрированные задания
Windows остаются без изменений. Для офлайн-подготовки нужен broker_enabled=false
в EDGE. При работающем Edge AMQP обычный plan сохраняет доступ камер и Health.
Один экземпляр каждого задания, InteractiveToken и LeastPrivilege.
Время локальное. Зарегистрированному HealthCollect отведено 210 секунд с учётом 180 секунд пробы. Камеры ежечасно 09:45–20:45, Health в 13:15.
Отправители камер и Health независимо каждые пять минут с 09:02 и 09:04
до 21:24 и при входе. Edge catch-up при входе, 09:05 и 21:05. WebDAV shadow
каждые 30 минут 09:10–20:10 только после явного opt-in. Edge send отсутствует.
Обычный Operator не запускает эту группу. Перед регистрацией проверьте
пути, SID, часы, отдельные grants и привязанный loopback SSH-туннель.

1. После окончания предыдущего прогона проверьте drain и подтверждения
   сервера. Сохраните XML, код и состояние старого комплекта. Исключите
   параллельную запись. Перенесите историю и сверьте ID, байты и счётчики.
2. Только после разрешения на переключение проверьте по одному сообщению
   камер и Health вплоть до проекции. Отдельно согласуйте регистрацию
   Edge и shadow. Не включайте отправку Edge до серверной проверки.
3. STOP в корне версии запрещает новые запуски через Run.ps1 и host.exe.
   SEND_STOP закрывает целевые отправители. Уже начатый проход может
   завершиться. Прямые ручные вызовы Python обходят обёртку, поэтому при
   остановке их не запускайте. Для отката установите STOP, отключите только
   новые XML и дождитесь завершения процессов. При необходимости выполните
   `Install.ps1 -Action Detach` для удаления только своей привязки HKCU.
4. Сохраните актуальные базы после остановки. Переведите совместимый старый
   код на актуальные очереди, сверьте ID, payload, ACK и pending, восстановите
   прежние HKCU и XML. Если старый код требует фиксированные пути, исчерпал
   deadline или несовместим со схемой, оставьте STOP и согласуйте перенос.
   Не включайте просроченные XML и не откатывайте историю на старую копию.
