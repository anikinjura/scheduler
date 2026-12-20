# `BaseReportParser._handle_simple_extraction`

Метод для извлечения данных при simple processing_type.
Использует конфигурацию data_extraction для извлечения значения из элемента страницы
с применением селектора, регулярного выражения и постобработки.

```python
_handle_simple_extraction(self, step_config)
```

Источник: [BaseReportParser._handle_simple_extraction](../../core/base_report_parser.py#L1231-L1267).

- Не путать найденный строковый «0» с отсутствующим или непарсибельным значением: строгие ветки DOM и их фикстуры в test_strict_dom_extraction.py.

См. [указатель класса](README.md).
