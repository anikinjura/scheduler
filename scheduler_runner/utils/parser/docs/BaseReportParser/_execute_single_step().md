# `BaseReportParser._execute_single_step`

Метод для выполнения одного шага в мульти-шаговом процессе.
Временно обновляет конфигурацию для выполнения конкретного шага,
выполняет навигацию и извлекает данные в соответствии с типом обработки.

```python
_execute_single_step(self, step_config)
```

Источник: [BaseReportParser._execute_single_step](../../core/base_report_parser.py#L902-L973).

- Выбирает обработчик извлечения через _extract_step_result; в отчёте различаются dom, api и dom_fallback. Ошибка AUTH_REQUIRED должна дойти до прекращения пакета вместо тихого нуля.

См. [указатель класса](README.md).
