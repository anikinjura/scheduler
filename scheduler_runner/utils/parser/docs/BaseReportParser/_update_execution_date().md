# `BaseReportParser._update_execution_date`

Обновление даты выполнения на основе аргументов командной строки,
конфигурации или текущего времени.

```python
_update_execution_date(self)
```

Источник: [BaseReportParser._update_execution_date](../../core/base_report_parser.py#L139-L163).

- Приоритет: report_date из аргументов → execution_date из конфига → локальная текущая дата по date_format (по умолчанию %Y-%m-%d). Результат записывается в self.config.

См. [указатель класса](README.md).
