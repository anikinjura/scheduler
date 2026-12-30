"""CopyScript's single shared attempt; no notification, scheduler or shutdown imports."""
from pathlib import Path

from scheduler_runner.utils.filesystem import FileSystemUtils, call_with_timeout, copy_recent_files
from ..operations.copy_result import CopyAttempt


def count_files_within_days(directory: Path, days: int, *, on_scan_error=None) -> int:
    import os
    from datetime import datetime, timedelta

    count = 0
    threshold_time = datetime.now() - timedelta(days=days)
    walk = os.walk(directory) if on_scan_error is None else os.walk(directory, onerror=on_scan_error)
    for root, _, files in walk:
        for file in files:
            file_path = Path(root) / file
            try:
                if datetime.fromtimestamp(file_path.stat().st_mtime) >= threshold_time:
                    count += 1
            except Exception as exc:
                if on_scan_error is not None:
                    on_scan_error(exc)
                continue
    return count


class CopyFailure(Exception):
    """Копирование не выполнено по понятной причине; текст — для уведомления."""


def run_attempt(input_dirs, output_dir, *, max_age_days, conflict_mode, logger,
                shutdown_enabled=False, shutdown_if_no_files=False, dest_timeout=60,
                fs=FileSystemUtils, timeout=call_with_timeout, count=count_files_within_days,
                copier=copy_recent_files, validate_destination=None):
    failure = None
    should_shutdown = False
    encountered = None
    copied_files = skipped_files = errors = 0
    complete = True
    reason = "source_unavailable"
    scan_errors = 0

    def incomplete(_exc):
        nonlocal scan_errors
        scan_errors += 1

    try:
        source_dirs = []
        for input_dir in input_dirs:
            validated = fs.validate_readable_path(Path(input_dir))
            if not validated:
                raise CopyFailure(f"исходная директория недоступна для чтения: {input_dir}")
            source_dirs.append(validated)

        reason = "destination_unavailable"
        if validate_destination is None:
            finished, dest_dir = timeout(fs.validate_writable_path, dest_timeout, Path(output_dir))
        else:
            finished, dest_dir = True, validate_destination(output_dir)
        if not finished:
            reason = "destination_timeout"
            raise CopyFailure(f"хранилище {output_dir} не отвечает дольше {dest_timeout} с (зависло)")
        if not dest_dir:
            raise CopyFailure(f"целевая директория недоступна для записи: {output_dir}")

        logger.info("Старт копирования: %s -> %s (порог: %s дней)", ", ".join([str(p) for p in source_dirs]), dest_dir, max_age_days)

        reason = "copy_error"
        count_options = {"on_scan_error": incomplete} if count is count_files_within_days else {}
        files_to_copy = encountered = sum(count(source_dir, max_age_days, **count_options) for source_dir in source_dirs)
        logger.info("Обнаружено %s файлов, подходящих под критерии копирования", files_to_copy)

        if files_to_copy == 0:
            reason = "no_files"
            logger.warning("Нет файлов для копирования по указанным критериям")
            should_shutdown = shutdown_enabled and shutdown_if_no_files
        else:
            for source_dir in source_dirs:
                logger.info("Копирование из источника: %s", source_dir)
                # Helper can abort before returning its per-root counters.
                complete = False
                copy_options = {"on_scan_error": incomplete} if copier is copy_recent_files else {}
                file_result = copier(
                    src=source_dir,
                    dst=dest_dir,
                    days_threshold=max_age_days,
                    conflict_mode=conflict_mode,
                    logger=logger,
                    **copy_options,
                )
                copied_files += file_result.get("CopiedFiles", 0)
                skipped_files += file_result.get("SkippedFiles", 0)
                errors += file_result.get("FileCopyingErrors", 0)
                complete = True

            logger.info("Файлов скопировано: %d, пропущено: %d, ошибок: %d", copied_files, skipped_files, errors)
            should_shutdown = shutdown_enabled and ((copied_files > 0 or skipped_files > 0) or shutdown_if_no_files)
            # Ошибки по отдельным файлам — тоже сбой: 144, 10.10.2026 «Диск-О:» отключился посреди копирования,
            # 12139 из 14715 файлов не скопированы, а задача считалась успешной и молчала
            reason = ("partial" if copied_files or skipped_files else "copy_error") if errors else (
                "copied" if copied_files else "skipped" if skipped_files else "copy_error")
            if errors:
                failure = (f"не скопировано {errors} из {files_to_copy} файлов (скопировано {copied_files}, "
                           f"уже были {skipped_files}) — хранилище недоступно или отключилось во время копирования")
                logger.error("Копирование выполнено с ошибками: %s", failure)

    except CopyFailure as e:
        logger.critical("Копирование не выполнено: %s", e)
        failure = str(e)
    except Exception as e:
        logger.critical("Критическая ошибка: %s", str(e), exc_info=True)
        failure = f"ошибка {type(e).__name__}: {e}"

    if scan_errors:
        # Diagnostic only: do not activate failure notifications or change
        # the previous shutdown and exit decisions.
        complete = False
        if encountered == 0:
            encountered = None
        if not (copied_files or skipped_files):
            reason = "copy_error"
    if not complete and (copied_files or skipped_files):
        reason = "partial"
    return CopyAttempt(reason, encountered, copied_files, skipped_files, errors, complete), failure, should_shutdown
