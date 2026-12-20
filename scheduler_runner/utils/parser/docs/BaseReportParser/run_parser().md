# `BaseReportParser.run_parser`

Метод запуска парсера отчетов, определяющий последовательность вызова методов
Переопределяет метод родительского класса для добавления специфичной логики обработки отчетов
Поддерживает только мульти-шаговую обработку.

```python
run_parser(self, save_to_file: bool=True, output_format: str='json') -> Dict[str, Any]
```

Источник: [BaseReportParser.run_parser](../../core/base_report_parser.py#L377-L438).

- Переопределяет [BaseParser.run_parser](../BaseParser/run_parser%28%29.md).
- Отдельная сессия: startup/login → _run_single_date_in_current_session → logout → close в finally. CLI фасада и пакетный запуск имеют отдельные сигнатуры; здесь save_to_file=True.

См. [указатель класса](README.md).
