# Конкретные парсеры Ozon

У обоих родитель `OzonReportParser`. `MultiStepOzonParser` собирает многошаговый отчёт; `OzonAvailablePvzParser` выполняет инвентаризацию вариантов выпадающего списка, а не отчётный batch. `main(logger=None)` у первого — функция модуля, не метод экземпляра. Для внешнего кода предпочтителен фасад.

## MultiStepOzonParser

```python
__init__(self, config: Dict[str, Any], args=None, logger=None)
get_report_type(self) -> str
extract_report_data(self) -> Dict[str, Any]
login(self) -> bool
logout(self) -> bool
```

## OzonAvailablePvzParser

```python
get_report_type(self) -> str
extract_report_data(self) -> Dict[str, Any]
login(self) -> bool
logout(self) -> bool
run_discovery(self, save_to_file: bool=False, output_format: str='json') -> Dict[str, Any]
```


**Опора:** [MultiStepOzonParser](../../implementations/multi_step_ozon_parser.py), [OzonAvailablePvzParser](../../implementations/ozon_available_pvz_parser.py).
