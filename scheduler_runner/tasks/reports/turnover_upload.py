"""Project turnover results onto the summary and unified detail sheets."""

from datetime import datetime, timedelta, timezone

from .config.scripts.turnover_google_sheets_config import (
    POSTINGS,
    SHEET_COLUMNS,
    SHEET_KEYS,
    SUMMARY,
)

MOSCOW = timezone(timedelta(hours=3))


def _sheet_text(value):
    # The shared uploader writes with USER_ENTERED. Preserve externally supplied text.
    if value.lstrip().startswith(("=", "+", "-", "@")) or value.startswith("'"):
        return "'" + value
    return value


def build_turnover_rows(report, updated_at=None):
    updated = (updated_at or datetime.now(MOSCOW)).astimezone(MOSCOW)
    timestamp = updated.strftime("%d.%m.%Y %H:%M:%S")
    identity = (datetime.fromisoformat(report["date"]).strftime("%d.%m.%Y"), report["pvz"])

    postings = []
    for row in report["details"]:
        moment = datetime.fromisoformat(row["giveout_moment"])
        if moment.utcoffset() is None:
            raise ValueError(f"Giveout timestamp has no timezone for posting {row['posting_id']}")
        local_moment = moment.astimezone(MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
        key = (*identity, row["posting_id"])
        amount = row.get("amount_kopecks")
        exemplars = sorted(row["exemplars"], key=lambda exemplar: int(exemplar["id"]))
        ids = [exemplar["id"] for exemplar in exemplars]
        if len(ids) != len(set(ids)):
            raise ValueError(f"Duplicate exemplar ID for posting {row['posting_id']}")
        # A giveout with no exemplars must still have one detail row and retain
        # the posting value. The sentinel cannot collide with numeric Ozon IDs.
        if not exemplars:
            exemplars = [{"id": "НЕТ", "name": "", "is_returned": ""}]
        for index, exemplar in enumerate(exemplars):
            contribution = (amount / 100 if index == 0 else 0) if amount is not None else ""
            postings.append((*key, row["posting_number"], local_moment,
                             amount / 100 if amount is not None else "",
                             "Получена" if amount is not None else "Не получена",
                             _sheet_text(row.get("error", "")), timestamp,
                             exemplar["id"], _sheet_text(exemplar["name"]),
                             exemplar["is_returned"], contribution))

    summary = (*identity, report["reported_rows"], report["unique_postings"], report["priced_postings"],
               report["amount_kopecks"] / 100,
               "Полностью" if report["status"] == "complete" else "Частично", timestamp)
    return {
        name: [dict(zip(SHEET_COLUMNS[name], row, strict=True)) for row in rows]
        for name, rows in ((POSTINGS, postings), (SUMMARY, [summary]))
    }


def upload_turnover(report):
    from scheduler_runner.utils.uploader.core.providers.google_sheets.google_sheets_data_models import (
        ColumnDefinition,
        TableConfig,
    )
    from .reports_upload import prepare_connection_params, run_google_sheets_upload_with_retry, upload_records
    from scheduler_runner.utils.logging import configure_logger

    rows_by_sheet = build_turnover_rows(report)
    connection = prepare_connection_params()
    logger = configure_logger("reports_domain", "TurnoverUploader")
    # Write detail rows first. Publish the summary only after successful detail uploads.
    for name, rows in rows_by_sheet.items():
        if not rows:
            continue
        keys = SHEET_KEYS[name]
        config = TableConfig(
            worksheet_name=name,
            id_column=keys[-1],
            columns=[ColumnDefinition(column, required=column in keys, unique_key=column in keys)
                     for column in SHEET_COLUMNS[name]],
            unique_key_columns=list(keys),
        )
        params = dict(connection, WORKSHEET_NAME=name, TABLE_CONFIG=config)
        result = run_google_sheets_upload_with_retry(
            upload_callable=lambda: upload_records(rows, params, logger, "batch"), logger=logger,
        )
        if not result.get("success") or result.get("uploaded") != len(rows):
            raise RuntimeError(f"Could not upload all rows to {name}: {result.get('error', result.get('uploaded'))}")
        logger.info("TURNOVER_UPLOAD sheet=%s rows=%d", name, len(rows))
        print(f"{name}: {len(rows)} rows uploaded")
