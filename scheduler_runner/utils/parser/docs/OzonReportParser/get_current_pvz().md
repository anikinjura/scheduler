# `OzonReportParser.get_current_pvz`

Извлекает текущий выбранный ПВЗ с помощью селектора из конфигурации.

```python
get_current_pvz(self) -> str
```

Источник: [OzonReportParser.get_current_pvz](../../core/ozon_report_parser.py#L235-L295).

- Чтение выбранного ПВЗ из интерфейса и доступного кэша не равно проверке контекста через API. Для решения о продолжении используйте ensure_correct_pvz.

См. [указатель класса](README.md).
