# Общие утилиты Scheduler

| Утилита | Контракт и ограничение |
|---|---|
| [filesystem.py](filesystem.py) | Удаление старых файлов, пустых каталогов и датированных папок — разные функции. `remove_old_dated_folders` поддерживает бюджет времени и глубину; `copy_recent_files` обрабатывает конфликты копирования. Проверка читаемости/записываемости возвращает `Path` либо `None`, а не разрешение будущей операции. |
| [logging.py](logging.py) | `configure_logger` настраивает уровни, ротацию, расположение и хранение; `ensure_logger_artifacts_dir` выбирает каталог под логи и применяет очистку. Не переносите отладочные HTML/скриншоты или исходные логи с секретами в отчёт. |
| [subprocess.py](subprocess.py) | `run_subprocess(..., timeout=60, ..., no_timeout_control=False)`: lock по PID и отметка окна. В обычной ветке ожидает завершения и убивает по таймауту. При `no_timeout_control=True` факт запуска нельзя считать успешным завершением задачи. |
| [timing.py](timing.py) | `should_run_now`: hourly работает при вызове, при заданном окне проверяет `start ≤ now < end`; daily проверяет час (минуты валидируются, но не определяют вызов), once возвращает False. Планировщик ОС отдельно инициирует запуск. |
| [schedule_utils.py](schedule_utils.py) | Собирает `SCHEDULE` из конфигов домена; это не создание заданий на Windows. Импорт конфигов не заменяет сверку действующих параметров. |
| [system.py](system.py) | Транслитерация и платформенная команда выключения. Последняя — реальный побочный эффект, для проверки нужна подмена. |

`call_with_timeout(func, timeout, *args, **kwargs)` ждёт фоновый поток. При таймауте возвращает `(False, None)` **без отмены** вызова; исключение завершившейся операции пробрасывается. После таймаута не предполагайте, что операция не успела записать данные.

Справочники пакетов: [parser](parser/docs/README.md), [uploader](uploader/docs/README.md), [notifications](notifications/docs/README.md). Настройка среды и задачи ОС — [DOC-02](../../docs/documentation-sync/02-runtime-and-deployment.md); сценарии отчётного пайплайна — [DOC-04](../../docs/documentation-sync/04-reports-and-storage.md).

**Опора:** [filesystem.py](filesystem.py), [logging.py](logging.py), [subprocess.py](subprocess.py), [timing.py](timing.py), [schedule_utils.py](schedule_utils.py), [system.py](system.py), [test_timing.py](tests/test_timing.py).
