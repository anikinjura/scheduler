# Google Sheets: провайдер и модель таблицы

`GoogleSheetsReporter(credentials_path, spreadsheet_name, worksheet_name=None, table_config=None)` выполняет фактические вызовы gspread. `TableConfig` задаёт лист, заголовки, типы колонок и состав уникального ключа; `ColumnDefinition` отделяет вводимые, вычисляемые и формульные поля. Проверяйте реальные заголовки отдельно от конфигурации.

- `upsert_rows_batch` читает колонки ключа пакетно, обновляет подходящие строки, добавляет отсутствующие и отдельно заполняет формулы, если для них требуются номера новых строк. Это несколько операций; общий результат не гарантирует атомарное «всё или ничего». Проверяйте ошибки, неоднозначные ключи и результаты каждой строки.
- `get_rows_by_unique_keys` поддерживает `first_only` и `raise_on_duplicate` (по умолчанию True и False). `get_row_by_unique_keys` — обёртка чтения одной строки. Требование строгой уникальности нельзя вывести из выбора первой найденной строки.
- `check_missing_items` читает покрытие с лимитом ожидаемых ключей и опциональным лимитом строк. Ошибку или усечённый результат не выдавать за полное покрытие.
- `QuotaBackoffHTTPClient`, `retry_on_api_error` и снимки статистики запросов обслуживают повторы/наблюдаемость; вызовы с записью не следует считать автоматически идемпотентными. Проверки квот, формул и покрытия должны подменять worksheet / HTTP, а не обращаться к рабочей таблице.

**Опора:** [google_sheets_core.py](../../../core/providers/google_sheets/google_sheets_core.py), [google_sheets_data_models.py](../../../core/providers/google_sheets/google_sheets_data_models.py), [test_google_sheets_quota_retry.py](../../../core/tests/test_google_sheets_quota_retry.py), [test_google_sheets_formula_columns.py](../../../core/tests/test_google_sheets_formula_columns.py), [test_google_sheets_coverage_check.py](../../../core/tests/test_google_sheets_coverage_check.py).
