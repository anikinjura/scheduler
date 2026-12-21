# Приёмка хотфикса
Архив накладывается на чистый `32588ad`, без удаления файлов, commit и push. Внутри планы, ТЗ и результаты отдельных проверок. Изменения предназначены для повторного ревью, не для рабочего ПВЗ.

Подтверждённые сценарии: конфликтный ключ не блокирует вторую запись; временный сбой чтения переживает перезапуск, не мешает уже готовым фактам и не повторяет POST после неизвестного результата; все пять ссылок проверяются для v1/v17 при обычном чтении и при сверке. Shutdown тестируется только через подмену системной команды.

Команды:
```sh
lab=$(mktemp -d)
for mode in test production; do
  printf '[DEFAULT]\nPVZ_ID=LAB-001\nENV_MODE=%s\n' "$mode" > "$lab/$mode.ini"
  PVZ_CONFIG_PATH="$lab/$mode.ini" python -m pytest -q \
    scheduler_runner/tasks/cameras/tests/test_{cloud_hang,copy_script}.py \
    tools/agent-lab/test_{shutdown_safety,compose_profiles,compose_queue_isolation,receiver,acceptance_synthetic}.py
done
PVZ_CONFIG_PATH="$lab/test.ini" python -m pytest -q tools/agent-lab
```

Рабочие Corteza, Windows и реальное выключение не проверялись. Обновлять лабораторную копию только после остановки старого worker. Новая таблица сроков повтора не переписывает факты или квитанции.
