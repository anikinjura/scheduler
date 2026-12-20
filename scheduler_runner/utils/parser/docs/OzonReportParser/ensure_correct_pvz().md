# `OzonReportParser.ensure_correct_pvz`

Проверяет, что выбран правильный ПВЗ, и при необходимости переключает его.

```python
ensure_correct_pvz(self) -> bool
```

Источник: [OzonReportParser.ensure_correct_pvz](../../core/ozon_report_parser.py#L416-L426).

- Выбирает проверку контекста ПВЗ по режиму DOM или API/capture. В API-режиме ответ текущего магазина подтверждает состояние страницы; селектор интерфейса нужен при переключении.

См. [указатель класса](README.md).
