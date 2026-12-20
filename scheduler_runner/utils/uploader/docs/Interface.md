# Интерфейс загрузчика

```python
upload_data(data: Dict[str, Any], connection_params: Dict[str, Any], logger=None, **kwargs) -> Dict[str, Any]
upload_batch_data(data_list: List[Dict[str, Any]], connection_params: Dict[str, Any], logger=None, **kwargs) -> Dict[str, Any]
test_connection(connection_params: Dict[str, Any], logger=None) -> Dict[str, Any]
check_missing_items(filters: Dict[str, Any], connection_params: Dict[str, Any], logger=None, **kwargs) -> Dict[str, Any]
```

`connection_params` передаётся новой реализации как конфигурация; дополнительные `kwargs` участвуют в её формировании. В фасаде не заявлен отдельный сервер или выбор backend. `upload_data` и `upload_batch_data` после успешного `connect()` вызывают соответствующий метод и отключение. Ошибка подключения даёт словарь с `success=False`. `test_connection` вызывает реальное подключение и не предназначен для безсетевого теста без подмены.

`check_missing_items` читает покрытие по фильтрам `date_range` (`<поле>_from`, `<поле>_to`), `list` и `value` из конфигурации ключей; возвращает `action='coverage_check'`, а результаты, статистику и диагностику — в `data` при успешной проверке. `strict_headers` по умолчанию True и `max_expected_keys` по умолчанию 100000 берутся из Reporter. `max_scan_rows` опционален. `missing_items` и фактическую ошибку/ограничение чтения не следует смешивать.

**Опора:** [interface.py](../interface.py), [GoogleSheetsReporter.check_missing_items](../core/providers/google_sheets/google_sheets_core.py), [test_google_sheets_coverage_check.py](../core/tests/test_google_sheets_coverage_check.py).
