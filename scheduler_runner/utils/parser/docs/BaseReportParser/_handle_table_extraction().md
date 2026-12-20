# `BaseReportParser._handle_table_extraction`

Метод для извлечения данных при table processing_type.
Использует конфигурацию table_processing для извлечения данных из HTML-таблицы
с помощью существующего метода extract_table_data.

```python
_handle_table_extraction(self, step_config)
```

Источник: [BaseReportParser._handle_table_extraction](../../core/base_report_parser.py#L1269-L1312).

- Конфиг задаёт таблицу и колонки; проверяйте смысл пустого результата по ветке и конфигу, а не подставляйте 0 вместо ошибки.

См. [указатель класса](README.md).
