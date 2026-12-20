# `BaseReportParser._parse_arguments`

Разбор аргументов командной строки.

```python
_parse_arguments(self, args=None)
```

Источник: [BaseReportParser._parse_arguments](../../core/base_report_parser.py#L112-L137).

- Поддерживает --report_date / --date / -d, dest report_date; при args=None берёт sys.argv[1:], использует parse_known_args. Это не список флагов внешнего smoke-скрипта.

См. [указатель класса](README.md).
