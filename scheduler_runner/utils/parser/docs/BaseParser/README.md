# BaseParser

Наследование: `BaseParser → ABC`.

Базовый lifecycle: запуск Edge, вход, навигация, извлечение и закрытие. Хуки входа, навигации, извлечения и выхода абстрактны. Профиль выбирается в runtime; при snapshot возможны закрытие Edge и перенос данных сессии. Методы DOM не дают гарантий бизнес-полноты.

Внешние вызовы: [фасад](../ParserInvocation/README.md) · [реализации](../Implementations/README.md) · [диагностика](../DEBUG_GUIDE.md).

## Страницы методов

- [__init__()](__init__%28%29.md)
- [_cleanup_lock_files()](_cleanup_lock_files%28%29.md)
- [_click_element()](_click_element%28%29.md)
- [_extract_standard_table_data()](_extract_standard_table_data%28%29.md)
- [_get_checkbox_state()](_get_checkbox_state%28%29.md)
- [_get_current_user()](_get_current_user%28%29.md)
- [_get_default_browser_user_data_dir()](_get_default_browser_user_data_dir%28%29.md)
- [_select_option_from_dropdown()](_select_option_from_dropdown%28%29.md)
- [_set_checkbox_state()](_set_checkbox_state%28%29.md)
- [_terminate_browser_processes()](_terminate_browser_processes%28%29.md)
- [close_browser()](close_browser%28%29.md)
- [extract_data()](extract_data%28%29.md)
- [extract_table_data()](extract_table_data%28%29.md)
- [get_element_value()](get_element_value%28%29.md)
- [login()](login%28%29.md)
- [logout()](logout%28%29.md)
- [navigate_to_target()](navigate_to_target%28%29.md)
- [run_parser()](run_parser%28%29.md)
- [set_element_value()](set_element_value%28%29.md)
- [setup_browser()](setup_browser%28%29.md)

**Опора:** [BaseParser](../../core/base_parser.py#L48-L2126), [test_base_parser.py](../../core/tests/test_base_parser.py).
