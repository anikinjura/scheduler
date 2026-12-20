# BaseReportParser

Наследование: `BaseReportParser → BaseParser`.

Отчётный lifecycle переопределяет `run_parser` и `navigate_to_target`. `setup_browser` и общие DOM-операции наследуются. Для пакетных запусков используются `run_parser_batch`, `run_job`, `run_jobs_for_pvz`, `run_jobs_batch`; публичные входы перечислены в фасаде. `AUTH_REQUIRED` прекращает пакет; ошибки шагов дают `partial` или `failed`. `DATA_SOURCE_MODE` задаёт DOM/API/shadow/fallback, а не права доступа к браузеру.

Внешние вызовы: [фасад](../ParserInvocation/README.md) · [реализации](../Implementations/README.md) · [диагностика](../DEBUG_GUIDE.md).

## Страницы методов

- [__filter_structure_by_available_keys()](__filter_structure_by_available_keys%28%29.md)
- [__init__()](__init__%28%29.md)
- [_aggregate_nested_results()](_aggregate_nested_results%28%29.md)
- [_aggregate_values()](_aggregate_values%28%29.md)
- [_apply_post_processing()](_apply_post_processing%28%29.md)
- [_build_url_filter()](_build_url_filter%28%29.md)
- [_click_element()](_click_element%28%29.md)
- [_combine_step_results()](_combine_step_results%28%29.md)
- [_execute_multi_step_processing()](_execute_multi_step_processing%28%29.md)
- [_execute_single_step()](_execute_single_step%28%29.md)
- [_extract_standard_table_data()](_extract_standard_table_data%28%29.md)
- [_extract_value_by_config()](_extract_value_by_config%28%29.md)
- [_get_checkbox_state()](_get_checkbox_state%28%29.md)
- [_get_common_url_prefix()](_get_common_url_prefix%28%29.md)
- [_get_current_timestamp()](_get_current_timestamp%28%29.md)
- [_get_current_user()](_get_current_user%28%29.md)
- [_get_default_browser_user_data_dir()](_get_default_browser_user_data_dir%28%29.md)
- [_handle_nested_processing()](_handle_nested_processing%28%29.md)
- [_handle_simple_extraction()](_handle_simple_extraction%28%29.md)
- [_handle_table_extraction()](_handle_table_extraction%28%29.md)
- [_handle_table_nested_extraction()](_handle_table_nested_extraction%28%29.md)
- [_parse_arguments()](_parse_arguments%28%29.md)
- [_replace_placeholders_recursive()](_replace_placeholders_recursive%28%29.md)
- [_terminate_browser_processes()](_terminate_browser_processes%28%29.md)
- [_update_config_for_step()](_update_config_for_step%28%29.md)
- [_update_execution_date()](_update_execution_date%28%29.md)
- [extract_report_data()](extract_report_data%28%29.md)
- [format_report_output()](format_report_output%28%29.md)
- [get_common_report_info()](get_common_report_info%28%29.md)
- [get_report_type()](get_report_type%28%29.md)
- [navigate_to_target()](navigate_to_target%28%29.md)
- [run_parser()](run_parser%28%29.md)
- [save_report()](save_report%28%29.md)
- [setup_browser()](setup_browser%28%29.md)

**Опора:** [BaseReportParser](../../core/base_report_parser.py#L49-L2411), [test_base_report_parser.py](../../core/tests/test_base_report_parser.py).
