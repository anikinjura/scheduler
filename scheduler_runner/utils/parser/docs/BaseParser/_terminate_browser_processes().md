# `BaseParser._terminate_browser_processes`

Очищает driver-процессы и lock-файлы, не трогая пользовательский Edge по умолчанию.

```python
_terminate_browser_processes(self)
```

Источник: [BaseParser._terminate_browser_processes](../../core/base_parser.py#L1181-L1260).

- На Windows ищет bootstrap-драйверы и вызывает taskkill по имени. Edge добавляется к завершению только при FORCE_TERMINATE_BROWSER_PROCESSES; сначала используется штатное закрытие. Значение по умолчанию внутри метода False, но поставляемый базовый snapshot-конфиг задаёт True. Не считать изолированным вызовом.

См. [указатель класса](README.md).
