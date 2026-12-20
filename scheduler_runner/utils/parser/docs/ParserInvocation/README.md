# ParserInvocation: фасад запуска

```python
execute_parser_internal(*, parser_api='legacy', pvz_id=PVZ_ID, execution_dates=None, jobs=None, result_mode='batch', save_to_file=False, output_format='json', logger=None, restore_pvz=None)
run_parsing_microservice(execution_date=None, pvz_id=PVZ_ID, logger=None)
run_batch_parsing_microservice(execution_dates=None, pvz_id=PVZ_ID, logger=None)
run_parsing_microservice_new_api(execution_date=None, pvz_id=PVZ_ID, logger=None)
run_batch_parsing_microservice_new_api(execution_dates=None, pvz_id=PVZ_ID, logger=None)
invoke_parser_for_single_date(*, execution_date=None, parser_api='legacy', pvz_id=PVZ_ID, logger=None)
execute_parser_jobs_for_pvz(jobs, parser_api='legacy', logger=None)
invoke_parser_for_pvz(*, parser_api='legacy', pvz_id=None, execution_dates=None, jobs=None, logger=None, restore_pvz=None)
invoke_parser_for_grouped_jobs(*, grouped_jobs, pvz_ids=None, parser_api='legacy', logger=None)
invoke_available_pvz_discovery(*, pvz_id=PVZ_ID, logger=None, save_to_file=False, output_format='json')
```

- По умолчанию фасад использует `parser_api='legacy'`; `'new'` маршрутизирует в `ParserJob` и `ParserJobResult`. Сингл возвращает данные одной даты или поднимает ошибку; при отсутствии даты берёт текущую. Пустой batch возвращает пустой структурированный результат. Пакет дат одного ПВЗ использует одну сессию; сгруппированный вход выполняет пакет по каждому ПВЗ.
- `restore_pvz` для `invoke_parser_for_pvz` задаёт, куда вернуть учётную запись после пакета. Восстановление — отдельный результат `pvz_restore`, не обещание успеха; при ошибке авторизации проверьте результат, а не предполагайте возврат.
- `should_retry_batch_in_visible_browser(*, batch_result, parser_config)` требует headless и обнаруженный сбой Selenium-сессии. Это повтор пакета, не произвольный повтор каждой ошибки. Отдельно существует fallback самого старта драйвера.
- `execute_parser_internal` строит нормализованные задания по датам и выбранному `pvz_id`; переданный объект job не является гарантией переноса произвольных дополнительных параметров.
- Discovery возвращает доступные варианты текущей учётной записи, не разрешения на отправку или выгрузку.

Контракты: [ParserJob, ReportDefinition, ParserRuntimeContext, ParserJobResult](../../core/contracts.py). В offline-примере подменяйте класс парсера; вызов фасада сам по себе использует Edge.

**Опора:** [ParserInvocation](../../parser_invocation.py), [batch lifecycle](../../core/base_report_parser.py), [test_pvz_restore.py](../../core/tests/test_pvz_restore.py).
