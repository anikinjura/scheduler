# `OzonReportParser.navigate_to_target`

Переопределенный метод навигации к целевой странице.
Сначала выполняет логику родительского класса (вычисление target_url и навигация),
затем добавляет специфичную логику проверки/установки правильного ПВЗ.

```python
navigate_to_target(self) -> bool
```

Источник: [OzonReportParser.navigate_to_target](../../core/ozon_report_parser.py#L644-L686).

- Переопределяет [BaseReportParser.navigate_to_target](../BaseReportParser/navigate_to_target%28%29.md).
- Разбирает переход и контекст конкретного ПВЗ с Ozon-спецификой; отличается от общей навигации BaseReportParser.

См. [указатель класса](README.md).
