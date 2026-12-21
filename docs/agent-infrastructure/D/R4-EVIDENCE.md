# R4, неполное перечисление копируемого архива

В новом наблюдении `countsComplete=false` означает, что прочитаны не все метаданные/каталоги. Если не подтверждён ни один подходящий файл, `encountered=null` и `reason=copy_error`; это не доказанное отсутствие файлов. Если часть уже скопирована/пропущена, outcome `partial`. Счётчик `errors` сохраняет старый смысл ошибок копирования отдельных файлов, а не количество всех отказов перечисления. Намерение legacy об уведомлении, exit и shutdown остаётся прежним. Логика `os.walk` и действия над файлами не меняются, добавлен только обработчик обнаружения ошибки; старый API по умолчанию сохраняется. Лимит аварийной остановки самого copy helper не был переработан.

Проверки:
```sh
lab=$(mktemp -d)
printf '[DEFAULT]\nPVZ_ID=LAB-001\nENV_MODE=production\n' > "$lab/ini"
PVZ_CONFIG_PATH="$lab/ini" PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -p no:cacheprovider scheduler_runner/tasks/cameras/tests/test_copy_script.py
(cd tools/agent-lab && PYTHONDONTWRITEBYTECODE=1 python -m unittest -q test_copy_scan_completeness test_copy_agent test_shutdown_safety)
```
