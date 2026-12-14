"""
turnover_report_config.py

Ежедневный отчёт об оценочной стоимости выдач (TurnoverReport).

Автозапуск приостановлен после HTTP 429. При возобновлении действует правило: список разрешённых
объектов не дублируется, а берётся из общего
``GIVEOUT_CARD_ENRICHMENT_ALLOWLIST`` в модуле отчёта.

Почему 21:20 и как это работает:

* развёрнутая задача планировщика обычно просыпается раз в час около :30;
* runner сортирует задачи по минуте запуска, поэтому в пробуждении 21:30
  сначала идёт KPI ``ReportsProcessor`` (21:10), затем TurnoverReport (21:20);
* после сортировки каждая задача отдельно проверяет свой wall-clock час
  (``timing.should_run_now`` сравнивает только ``now.hour``). Если KPI
  задержится и TurnoverReport будет проверен уже в 22:00, проверка часа не
  совпадёт и этот запуск будет пропущен без догоняющего запуска в тот же день.
"""

__version__ = '0.0.1'

from config.base_config import ENV_MODE, PVZ_ID

from scheduler_runner.tasks.reports.turnover_report import GIVEOUT_CARD_ENRICHMENT_ALLOWLIST

AUTO_RUN_ENABLED = False
MODULE_PATH = "scheduler_runner.tasks.reports.turnover_report"


def is_schedule_enabled(pvz_id, env_mode):
    """Return True only for the production run of an allowlisted PVZ.

    The shared allowlist is the single source of truth for the rollout gate;
    this config must not keep a second copy of the PVZ names.
    """
    mode = str(env_mode or "").strip().lower()
    pvz = str(pvz_id or "").strip()
    return AUTO_RUN_ENABLED and mode == "production" and pvz in GIVEOUT_CARD_ENRICHMENT_ALLOWLIST


TASK_CONFIG = {
    "name": "TurnoverReport",
    "module": MODULE_PATH,
    # --scheduled: publish only complete daily reports and keep the local JSON
    # snapshot under the project reports directory instead of requiring --output.
    # --close-edge: use the same Edge shutdown policy as the KPI parser task.
    "args": ["--scheduled", "--close-edge"],
    "schedule": "daily",
    "time": "21:20",
    "user": "operator",
    "timeout": 600,  # сбор выдач и карточек с запасом; runner не меняем
}

SCHEDULE = [TASK_CONFIG] if is_schedule_enabled(PVZ_ID, ENV_MODE) else []
