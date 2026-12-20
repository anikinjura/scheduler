# `BaseParser.run_parser`

Метод запуска парсера, определяющий последовательность вызова абстрактных методов.

```python
run_parser(self) -> Dict[str, Any]
```

Источник: [BaseParser.run_parser](../../core/base_parser.py#L2088-L2126).

- setup_browser → login → navigate_to_target → extract_data → logout. Отказ первых трёх шагов поднимает исключение; неуспех logout логируется. close_browser вызывается в finally.

См. [указатель класса](README.md).
