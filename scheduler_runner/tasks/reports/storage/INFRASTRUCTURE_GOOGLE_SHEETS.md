# Google Sheets для отчётов

Схема ниже сверена со статическими конфигами; фактические табличные права, формулы, Apps Script deployment и данные **не** проверялись. Не используйте рабочие таблицы и профиль Edge для пробного запуска. `ENV_MODE=test` переводит отчётное подключение на отдельно настроенную тестовую таблицу, но само по себе **не** отключает внешние вызовы.

## Листы и заголовки

| Лист | Заголовки по порядку / источник |
|---|---|
| `KPI` | `id, work_date, object_name, issued_packages, direct_flow, return_flow, reward_issued_packages, reward_direct_flow, reward_return_flow, total_reward, timestamp`; [KPI config](../config/scripts/kpi_google_sheets_config.py) |
| `KPI_FAILOVER_STATE` | `request_id, work_date, target_object_name, owner_object_name, status, claimed_by, claim_expires_at, last_error, attempt_no, source_run_id, updated_at, timestamp`; [state config](../config/scripts/kpi_failover_state_google_sheets_config.py) |
| `Оборот` и `Оборот_детали` | Используйте точные заголовки и ключи `SHEET_COLUMNS` / `SHEET_KEYS` по [конфигу оборота](../config/scripts/turnover_google_sheets_config.py), включая служебный ID экземпляра в детализации по правилам [адаптера](../turnover_upload.py). |
| `KPI_REWARD_RULES` | Справочник, который читает именованный диапазон `KPI_REWARD_RULES_RANGE` для [GET_REWARD](INFRASTRUCTURE_CustomFormulas.gs). Не заменяет бизнес-правила и не должен заполняться демонстрационными тарифами в рабочей книге. |

`work_date` на листах отформатировать как дату `DD.MM.YYYY`, а не менять формат данных внешнего CLI. ID KPI — формула `=B2&C2`, ключ — пара столбцов, не значение формулы. Награды KPI использует `GET_REWARD(тип; значение; дата; диапазон)`; итог — `=SUM(G2:I2)` в текущем шаблоне. Политика частичного отчёта описана [в инструкции запуска](../README.md); запрет публикации частичной суммы действует в плановом обороте, не в ручном `--upload`.

Состояния: `owner_pending`, `owner_success`, `owner_failed`, `failover_claimed`, `failover_success`, `failover_failed`, `claim_expired`. Признак `owner_silent` вычисляется оркестрацией и не является новым значением столбца. См. [протокол](failover_state_protocol.py).

## Подготовка изолированной поверхности

1. Сверить заголовки и источники схемы до использования [скрипта setup](INFRASTRUCTURE_SHEET_SETUP.gs). Предоставить отдельной сервисной учётке доступ только к утверждённой книге. Файл ключа и другие секреты — вне проекта, с ограниченными правами; путь выбирается кодом [настроек путей](../config/reports_paths.py). Не помещать значения секретов, IDs реальных книг, URL Web App и образцы рабочих записей в материалы проверки.
2. Для плановой координации Apps Script должен обслуживать отдельный [обработчик claim](INFRASTRUCTURE_failover_apps_script_try_claim.gs). Сверить требования к Script Properties в нём и настройки `FAILOVER_APPS_SCRIPT_URL` и `FAILOVER_SHARED_SECRET` с [построением запроса](google_sheets_store.py). Убедиться, что целевой скрипт выбирает нужный тестовый лист и умеет `create_if_missing`. Подстановка URL и вызов Web App не входят в DOC‑04.
3. Офлайн-тесты и безопасная конфигурация разобраны в [листе приёмки](../../../../docs/audit/checklists/DOC-04.md). `run_*_smoke.py` не являются безопасными по одному имени: сценарии Google, claim, VK, Telegram, формул и рабочего профиля не запускались.
