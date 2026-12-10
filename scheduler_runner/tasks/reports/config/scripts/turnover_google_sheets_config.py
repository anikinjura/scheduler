"""Headers and upsert keys for the turnover sheets."""

DATE = "Дата выдачи"
PVZ = "ПВЗ"
POSTING_ID = "ID отправления"
EXEMPLAR_ID = "ID экземпляра"
UPDATED_AT = "Обновлено, МСК"

SUMMARY = "Оборот"
POSTINGS = "Оборот_детали"
EXEMPLARS = "Товары_выдачи"

SHEET_COLUMNS = {
    SUMMARY: (
        DATE, PVZ, "Строк в отчёте Ozon", "Уникальных отправлений",
        "Отправлений со стоимостью", "Оценочная стоимость выдач, ₽",
        "Статус полноты", UPDATED_AT,
    ),
    POSTINGS: (
        DATE, PVZ, POSTING_ID, "Номер отправления", "Время выдачи, МСК",
        "Оценочная стоимость, ₽", "Статус получения стоимости", "Причина ошибки", UPDATED_AT,
    ),
    EXEMPLARS: (
        DATE, PVZ, POSTING_ID, EXEMPLAR_ID, "Наименование товара",
        "Признак возврата по данным Ozon", UPDATED_AT,
    ),
}

SHEET_KEYS = {
    SUMMARY: (DATE, PVZ),
    POSTINGS: (DATE, PVZ, POSTING_ID),
    EXEMPLARS: (DATE, PVZ, POSTING_ID, EXEMPLAR_ID),
}
