"""
CopyScript.py

Копирование видеофайлов в целевое хранилище:
- поддерживает несколько входных директорий (`INPUT_DIRS`) для объектов с несколькими локальными дисками;
- сохраняет обратную совместимость с `INPUT_DIR`;
- позволяет явно задать одиночный источник через `--source_dir`;
- проверка целевого хранилища — не дольше DEST_CHECK_TIMEOUT_SECONDS (зависший «Диск-О:» не держит задачу часами);
- если копирование не выполнено — уведомление (ВК/Telegram) и, при SHUTDOWN_ON_FAILURE, выключение компьютера как
  обычно: раньше ошибка молча оставляла компьютер включенным (144 не выключался 05–10.10.2026, и никто не знал).
"""
__version__ = "1.4.0"

import argparse
import logging
import sys
import time

from scheduler_runner.tasks.cameras.config.scripts.copy_config import SCRIPT_CONFIG, SCHEDULE
from scheduler_runner.tasks.cameras.copy_attempt import CopyFailure, count_files_within_days, run_attempt
from scheduler_runner.utils.filesystem import FileSystemUtils, call_with_timeout, copy_recent_files
from scheduler_runner.utils.logging import configure_logger, TRACE_LEVEL
from scheduler_runner.utils.notifications import send_notification
from scheduler_runner.utils.system import SystemUtils, shutdown_blocked_in_test


def parse_arguments(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Система копирования файлов по возрасту",
        epilog="Пример: python -m scheduler_runner.tasks.cameras.CopyScript --max_age_days 3 --source_dir D:/input --dest_dir D:/output --shutdown 60",
    )
    parser.add_argument("--max_age_days", "--days", type=int, help=f"Максимальный возраст файлов (по умолчанию: {SCRIPT_CONFIG['MAX_AGE_DAYS']})")
    parser.add_argument("--conflict_mode", type=str, choices=["skip", "rename"], help=f"Режим конфликта (по умолчанию: {SCRIPT_CONFIG['ON_CONFLICT']})")
    parser.add_argument("--source_dir", type=str, help="Явно задать один источник (перекрывает INPUT_DIRS/INPUT_DIR)")
    parser.add_argument("--dest_dir", type=str, help=f"Целевая директория (по умолчанию: {SCRIPT_CONFIG['OUTPUT_DIR']})")
    parser.add_argument("--detailed_logs", dest="detailed_logs", action="store_true", help="Включить детализированные логи")
    parser.add_argument("--no-detailed_logs", dest="detailed_logs", action="store_false", help="Отключить детализированные логи")
    parser.set_defaults(detailed_logs=None)
    parser.add_argument(
        "--shutdown",
        nargs="?",
        const=30,
        default=False,
        type=int,
        help="Выключить компьютер после копирования (минуты задержки перед выключением)",
    )
    parser.add_argument("--no-shutdown-delay", action="store_true", help="Отключить паузу перед выключением")
    return parser.parse_args(argv)


def send_failure_notification(reason: str, logger: logging.Logger) -> bool:
    """Уведомление о невыполненном копировании — через тот же транспорт, что у мониторинга камер."""
    connection_params = dict(SCRIPT_CONFIG.get("NOTIFICATION_CONNECTION_PARAMS") or {})
    if not connection_params:
        logger.warning("Параметры уведомлений не заданы, уведомление о сбое копирования не отправлено")
        return False
    notification_logger = configure_logger(
        user="cameras_domain",
        task_name="Notification",
        log_levels=[TRACE_LEVEL, logging.DEBUG],
        single_file_for_levels=False,
    )
    message = (
        f"🔴 ПВЗ: {SCRIPT_CONFIG.get('PVZ_ID', '-')}, записи камер не скопированы в облако: {reason}. "
        f"Записи остаются на компьютере. Проверьте «Диск-О:» (диск O:)."
    )
    result = send_notification(message=message, connection_params=connection_params, logger=notification_logger)
    if result.get("success", False):
        logger.info("Уведомление о сбое копирования отправлено")
        return True
    logger.error("Ошибка при отправке уведомления о сбое копирования: %s", result.get("error", "Неизвестная ошибка"))
    return False


def shutdown_computer(args: argparse.Namespace, logger: logging.Logger) -> None:
    if shutdown_blocked_in_test(logger):
        return
    if isinstance(args.shutdown, int):
        if not args.no_shutdown_delay:
            logger.info("Пауза перед выключением: %d минут", args.shutdown)
            time.sleep(args.shutdown * 60)
        else:
            logger.info("Пауза перед выключением отключена (--no-shutdown-delay)")
    logger.info("Проверка условий для выключения компьютера...")
    success = SystemUtils.shutdown_computer(logger=logger, force=False)
    if success:
        logger.info("Компьютер будет выключен через 60 секунд")
    else:
        logger.warning("Не удалось инициировать выключение компьютера")


def main(argv=None, *, result_callback=None) -> None:
    args = parse_arguments(argv) if argv is not None else parse_arguments()
    run_id = None
    if result_callback is not None:
        from uuid import uuid4
        try:
            run_id = str(uuid4())
        except Exception:
            result_callback = None

    max_age_days = args.max_age_days if args.max_age_days is not None else SCRIPT_CONFIG["MAX_AGE_DAYS"]
    conflict_mode = args.conflict_mode if args.conflict_mode is not None else SCRIPT_CONFIG["ON_CONFLICT"]
    detailed_logs = args.detailed_logs if args.detailed_logs is not None else SCRIPT_CONFIG["DETAILED_LOGS"]

    if args.source_dir:
        input_dirs = [args.source_dir]
    else:
        input_dirs = SCRIPT_CONFIG.get("INPUT_DIRS") or [SCRIPT_CONFIG["INPUT_DIR"]]
    output_dir = args.dest_dir if args.dest_dir else SCRIPT_CONFIG["OUTPUT_DIR"]

    logger = configure_logger(
        user=SCRIPT_CONFIG.get("USER", "operator"),
        task_name=SCRIPT_CONFIG.get("TASK_NAME", "CopyScript"),
        detailed=detailed_logs,
    )

    shutdown_enabled = SCRIPT_CONFIG.get("SHUTDOWN_ENABLED", True)
    dest_timeout = SCRIPT_CONFIG.get("DEST_CHECK_TIMEOUT_SECONDS", 60)
    attempt, failure, should_shutdown = run_attempt(
        input_dirs, output_dir, max_age_days=max_age_days, conflict_mode=conflict_mode,
        logger=logger, shutdown_enabled=shutdown_enabled,
        shutdown_if_no_files=SCRIPT_CONFIG.get("SHUTDOWN_IF_NO_FILES", False),
        dest_timeout=dest_timeout, fs=FileSystemUtils, timeout=call_with_timeout,
        count=count_files_within_days, copier=copy_recent_files,
    )
    if result_callback is not None:
        try:
            result_callback(run_id, attempt)
        except Exception:
            logger.warning("Локальная телеметрия копирования не записана")

    # Сначала уведомление, потом выключение (пауза перед ним — минуты)
    if failure:
        send_failure_notification(failure, logger)
        if shutdown_enabled and SCRIPT_CONFIG.get("SHUTDOWN_ON_FAILURE", True) and not should_shutdown:
            logger.info("Выключение компьютера несмотря на сбой копирования (SHUTDOWN_ON_FAILURE)")
            should_shutdown = True
    if args.shutdown and should_shutdown:
        shutdown_computer(args, logger)
    elif args.shutdown:
        if not shutdown_enabled:
            logger.info("Выключение компьютера отключено в конфигурации")
        else:
            logger.info("Выключение компьютера не требуется")
    logger.info("Процедура копирования завершена")
    if failure:
        sys.exit(1)


if __name__ == "__main__":
    main()
