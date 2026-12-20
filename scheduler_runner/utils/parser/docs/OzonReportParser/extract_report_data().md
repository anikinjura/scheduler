# `OzonReportParser.extract_report_data`

Переопределенный метод извлечения данных отчета.
Добавляет информацию о ПВЗ в результат.

```python
extract_report_data(self) -> Dict[str, Any]
```

Источник: [OzonReportParser.extract_report_data](../../core/ozon_report_parser.py#L688-L731).

- Переопределяет [BaseReportParser.extract_report_data](../BaseReportParser/extract_report_data%28%29.md).
- Ozon-слой задаёт отчётный контекст; MultiStepOzonParser переопределяет этот метод. Для фактического многошагового сбора используйте его реализацию и фасад.

См. [указатель класса](README.md).
