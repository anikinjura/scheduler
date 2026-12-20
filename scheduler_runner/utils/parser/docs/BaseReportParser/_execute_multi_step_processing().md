# `BaseReportParser._execute_multi_step_processing`

Основной метод для выполнения мульти-шаговой обработки.
Выполняет последовательную обработку всех шагов, определенных в конфигурации,
и объединяет результаты в соответствии с логикой агрегации.

```python
_execute_multi_step_processing(self, multi_step_config)
```

Источник: [BaseReportParser._execute_multi_step_processing](../../core/base_report_parser.py#L806-L877).

- Собирает результаты шагов и итоговый статус. Ошибка отдельного шага не превращается в успех всего отчёта. Статусы классификатора: success, partial, failed.

См. [указатель класса](README.md).
