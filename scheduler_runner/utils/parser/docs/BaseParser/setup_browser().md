# `BaseParser.setup_browser`

Настройка веб-браузера (Edge).

```python
setup_browser(self, browser_config: Optional[Dict[str, Any]]=None) -> bool
```

Источник: [BaseParser.setup_browser](../../core/base_parser.py#L161-L262).

- Сначала выполняется cleanup bootstrap, затем определяется runtime-профиль. Ошибка создания snapshot или отсутствие каталога возвращает False. Основная фаза делает до трёх попыток с паузой 3 с; повторная видимая фаза возможна только при запрошенном headless и распознанном падении запуска. При успешном старте подключается capture согласно режиму источника. Рабочий snapshot-конфиг включает FORCE_TERMINATE_BROWSER_PROCESSES и может закрыть Edge; не проверять на рабочем профиле.

См. [указатель класса](README.md).
