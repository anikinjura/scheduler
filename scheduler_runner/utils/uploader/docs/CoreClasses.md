# Базовые классы загрузчика

- `BaseUploader(config=None, logger=None)`: lifecycle `connect/disconnect`, проверка и трансформация данных в `upload_data`, делегирование записи в `_perform_upload`. Базовый `batch_upload` обрабатывает список построчно, возвращает итог и детали — это не транзакция.
- `BaseReportUploader(config=None, logger=None)` расширяет `BaseUploader`. Чтение файла выполняется через `load_report_from_file(file_path, format_type='auto')` (JSON/CSV/XML), загрузка через `upload_report(report_data, **kwargs)` или `upload_report_from_file(file_path, format_type='auto', **kwargs)`. Применяет метаданные отчёта, проверку структуры и форматирование; формат вывода — не гарантия корректности исходных значений.
- Базовые методы установления соединения, конечной записи и работы с провайдером не являются готовым backend. Сверяйте фактические переопределения `GoogleSheetsUploader`, особенно `batch_upload`.

Тесты в `core/tests` используют синтетические данные и подмену API. Не переносите туда реальный файл учётных данных.

**Опора:** [base_uploader.py](../core/base_uploader.py), [base_report_uploader.py](../core/base_report_uploader.py), [test_base_uploader.py](../core/tests/test_base_uploader.py), [test_base_report_uploader.py](../core/tests/test_base_report_uploader.py).
