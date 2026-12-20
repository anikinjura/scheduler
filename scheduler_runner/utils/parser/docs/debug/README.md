# Инструменты и границы диагностики

Основной порядок проверок в [руководстве](../DEBUG_GUIDE.md). Не считайте этот каталог набором безопасных офлайн-команд.

- [api_recon.py](api_recon.py) — Утилита исследования ответов через браузер. Не офлайн и не самостоятельный контракт API.
- [browser_counter_probe.js](browser_counter_probe.js) — Исторический диагностический вспомогательный файл; сначала прочитайте исходник и установите требуемую среду.
- [browser_overlay_probe.js](browser_overlay_probe.js) — Исторический диагностический вспомогательный файл; сначала прочитайте исходник и установите требуемую среду.
- [browser_pvz_dropdown_probe.js](browser_pvz_dropdown_probe.js) — Исторический диагностический вспомогательный файл; сначала прочитайте исходник и установите требуемую среду.
- [browser_selectors_probe.js](browser_selectors_probe.js) — Исторический диагностический вспомогательный файл; сначала прочитайте исходник и установите требуемую среду.
- [check_edge_remote_debugging.ps1](check_edge_remote_debugging.ps1) — Проверка среды Edge на Windows; проводить только в отдельном профиле/установке.
- [check_task_environment.cmd](check_task_environment.cmd) — Диагностика Windows-окружения и зависимостей проверки; результаты не копировать с секретами.
- [kpi_last_dates.py](kpi_last_dates.py) — Читает данные Google Sheets; требуется разрешённый тестовый источник, это не unit-тест.

Ручные smoke-сценарии лежат в [каталоге tests](../../tests); они могут открыть браузер реального пользователя, даже если не выполняют загрузку отчёта. Используйте синтетический профиль и отдельно согласованный адрес. URL, токены, рабочие ID, логи и cookies не включайте в материалы.

## Параметры ручных CLI (прочитаны из кода, не запускались)

| Сценарий | Флаги |
|---|---|
| Одна дата | `--pvz`, `--execution_date`, `--parser_api`, `--data_source`, `--pretty` |
| Пакет дат одного ПВЗ | `--pvz`, повторяемый `--execution_date`, `--parser_api`, `--pretty` |
| Сгруппированные пакеты | повторяемые `--pvz`, `--execution_date`, `--pvz_dates`, `--parser_api`, `--pretty` |
| Поиск доступных ПВЗ | `--pvz`, `--pretty`, `--save_to_file` |

`--parser_api` выбирает `legacy` или `new`. Только сценарий одной даты
принимает `--data_source` с вариантами, описанными в основном справочнике.
У базового отчётного класса отдельные псевдонимы `--report_date`, `--date`,
`-d`; не переносите их в smoke CLI. Открывать рабочий браузер для
проверки флагов не нужно.

**Опора:** [api_recon.py](api_recon.py), [check_edge_remote_debugging.ps1](check_edge_remote_debugging.ps1), [check_task_environment.cmd](check_task_environment.cmd), [kpi_last_dates.py](kpi_last_dates.py).
