# GoogleSheetsUploader

`GoogleSheetsUploader(config=None, logger=None)` наследует `BaseReportUploader`. На подключении проверяет наличие файла учётных данных и создаёт `GoogleSheetsReporter` с `CREDENTIALS_PATH`, `SPREADSHEET_ID`, `WORKSHEET_NAME`, `TABLE_CONFIG`. Имя поля конфигурации не обещает способ выбора таблицы: провайдер принимает это значение как `spreadsheet_name`. Не запускайте подключение с реальными реквизитами ради проверки документации.

- `_perform_upload(data, **kwargs)` передаёт одиночный upsert; стратегия берётся из аргумента, затем `UPLOAD_STRATEGY`, затем `update_or_append`.
- `batch_upload(data_list, **kwargs)` выбирает `upload_mode` из аргументов или `UPLOAD_MODE`. По умолчанию `row`; `batch` проверяет и трансформирует строки, передаёт их в `upsert_rows_batch` и восстанавливает позиции результатов. Проверяйте `uploaded`, `failed`, `details`, а не только общий флаг.
- `check_missing_items(filters, **kwargs)` делегирует чтение покрытия; при отсутствии подключения или исключении возвращает ошибку, а не утверждает, что покрытие полное.

См. [провайдер и ключи](../Providers/GoogleSheets/Components.md).

**Опора:** [google_sheets_uploader.py](../../implementations/google_sheets_uploader.py), [test_google_sheets_uploader.py](../../core/tests/test_google_sheets_uploader.py), [test_google_sheets_batch_upsert.py](../../core/tests/test_google_sheets_batch_upsert.py).
