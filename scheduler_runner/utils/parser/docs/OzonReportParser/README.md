# OzonReportParser

Наследование: `OzonReportParser → BaseReportParser → BaseParser`.

Добавляет проверку текущего ПВЗ, переключение, восстановление исходного контекста после пакета и обработку оверлеев. DOM и подтверждение через API/capture различаются. Конкретный многошаговый парсер и разведка доступных ПВЗ реализованы в соседнем справочнике.

Внешние вызовы: [фасад](../ParserInvocation/README.md) · [реализации](../Implementations/README.md) · [диагностика](../DEBUG_GUIDE.md).

## Страницы методов

- [__init__()](__init__%28%29.md)
- [_check_and_close_overlay()](_check_and_close_overlay%28%29.md)
- [_click_close_button()](_click_close_button%28%29.md)
- [_get_current_timestamp()](_get_current_timestamp%28%29.md)
- [_is_backdrop_active()](_is_backdrop_active%28%29.md)
- [_is_overlay_present()](_is_overlay_present%28%29.md)
- [ensure_correct_pvz()](ensure_correct_pvz%28%29.md)
- [extract_report_data()](extract_report_data%28%29.md)
- [get_current_pvz()](get_current_pvz%28%29.md)
- [navigate_to_target()](navigate_to_target%28%29.md)
- [set_pvz()](set_pvz%28%29.md)

**Опора:** [OzonReportParser](../../core/ozon_report_parser.py#L59-L1077), [test_ozon_report_parser.py](../../core/tests/test_ozon_report_parser.py).
