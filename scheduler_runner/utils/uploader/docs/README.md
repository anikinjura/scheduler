# Загрузчик отчётов

Локальный Python-пакет, не отдельный сервер. Действующий фасад [interface.py](../interface.py) создаёт `GoogleSheetsUploader`; отдельного выбора других провайдеров здесь нет.

- [Публичные функции](Interface.md): одна запись, пакет, проверка подключения и проверка покрытия.
- [Базовые классы](CoreClasses.md): проверка, трансформация, входные форматы и lifecycle.
- [GoogleSheetsUploader](Implementations/GoogleSheetsUploader.md): конфиг, режимы записи и ошибка части пакета.
- [Google Sheets Reporter и модель таблицы](Providers/GoogleSheets/Components.md): ключи, формулы, retry и лимиты.

Параметры окружения — [DOC-02](../../../../docs/documentation-sync/02-runtime-and-deployment.md). Когда и что выгружать — [DOC-04](../../../../docs/documentation-sync/04-reports-and-storage.md). Локальная проверка использует заглушки, не боевую таблицу. Зависимости: [requirements.txt](../requirements.txt).

Не путайте подключение с успешной записью, batch с транзакцией, проверку покрытия с записью недостающих строк; проверяйте результаты по строкам.

**Опора:** [interface.py](../interface.py), [google_sheets_uploader.py](../implementations/google_sheets_uploader.py), [requirements.txt](../requirements.txt).
