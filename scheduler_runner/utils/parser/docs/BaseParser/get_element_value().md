# `BaseParser.get_element_value`

Получение значения элемента.

```python
get_element_value(self, selector: str, element_type: str='input', attribute: Optional[str]=None, pattern: Optional[str]=None) -> str
```

Источник: [BaseParser.get_element_value](../../core/base_parser.py#L834-L935).

- Тип элемента, атрибут и regex-паттерн — отдельные параметры. Перед числовой агрегацией проверяйте потребителя: строковое чтение не равно достоверному числовому нулю.

См. [указатель класса](README.md).
