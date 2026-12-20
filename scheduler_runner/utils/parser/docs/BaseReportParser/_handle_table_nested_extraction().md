# `BaseReportParser._handle_table_nested_extraction`

Метод для извлечения данных при table_nested processing_type.
Сначала извлекает табличные данные, затем для каждой строки выполняет
вложенную обработку с использованием параметров nested_processing,
и агрегирует результаты в соответствии с конфигурацией агрегации.

```python
_handle_table_nested_extraction(self, step_config)
```

Источник: [BaseReportParser._handle_table_nested_extraction](../../core/base_report_parser.py#L1314-L1387).

- Обычный table и переход на вложенные страницы — разные режимы, которые выбирает processing_type. DOM-ветка не описывает API-обход списка идентификаторов.

См. [указатель класса](README.md).
