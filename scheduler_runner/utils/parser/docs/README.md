# Парсер отчётов Ozon

Справочник к `scheduler_runner/utils/parser`. Парсер читает данные, которые получает браузер, и возвращает отчёт. Запись KPI/оборота, выбор помощника и режимы загрузки относятся к [отчётному пайплайну](../../../../docs/documentation-sync/04-reports-and-storage.md), а параметры запуска к [среде и запуску](../../../../docs/documentation-sync/02-runtime-and-deployment.md).

| Вопрос | Раздел |
|---|---|
| Одна дата, пакет одного ПВЗ, сгруппированные задания | [Фасад ParserInvocation](ParserInvocation/README.md) |
| Lifecycle браузера и DOM | [BaseParser](BaseParser/README.md) |
| Многошаговая обработка, режим источника, агрегация | [BaseReportParser](BaseReportParser/README.md) |
| Контекст ПВЗ, оверлеи, восстановление | [OzonReportParser](OzonReportParser/README.md) |
| Действующие конкретные классы | [Реализации](Implementations/README.md) |
| Разбор ошибок | [Диагностика](DEBUG_GUIDE.md) |

## Режимы данных и ошибки

Поставляемая настройка `DEFAULT_DATA_SOURCE_MODE` — `api`, переопределения по ПВЗ заданы отдельным словарём (в этом снимке он пуст). Это утверждение о коде, не об активных установках. `dom` читает интерфейс; `shadow` возвращает DOM и сравнивает API; `api_with_dom_fallback` может вернуться к DOM при ошибке API, но не скрывает `AUTH_REQUIRED`. Шаг без `api_extraction` остаётся DOM-веткой. Отсутствие значения, ошибка и подтверждённый ноль различаются.

## Граница проверки

- Модульные проверки основаны на подменах драйвера, DOM и входных ответов. Назначение каждой проверки см. [в руководстве](DEBUG_GUIDE.md) — не запускать весь каталог smoke в рабочем окружении.
- Fixture/AST-прогон не открывает браузер. Ручные `tests/run_*_smoke.py` не являются офлайн-тестами: даже без выгрузки они могут запустить Edge, закрыть браузер пользователя, читать или менять рабочий контекст сессии. Не вставляйте реальные ПВЗ, URL, токены, профили или необезличенный HTML в примеры.
- Снимки HTML/экрана из `dump_debug_artifacts` чувствительны; берите отдельный тестовый каталог, не удаляйте существующие логи перед сравнением. История модернизации — [отдельная страница](MODERNIZATION_PLAN.md).

**Опора:** [parser_invocation.py](../parser_invocation.py), [ozon_report_config.py](../configs/base_configs/ozon_report_config.py), [base_report_parser.py](../core/base_report_parser.py).
