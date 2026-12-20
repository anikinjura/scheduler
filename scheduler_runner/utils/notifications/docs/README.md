# Уведомления: Telegram и VK

Фасад [interface.py](../interface.py):

```python
send_notification(message: Union[str, Dict[str, Any]], connection_params: Dict[str, str], logger=None, templates: Optional[Dict[str, str]]=None, **kwargs) -> Dict[str, Any]
send_batch_notifications(messages: list, connection_params: Dict[str, str], logger=None, templates: Optional[Dict[str, str]]=None, **kwargs) -> Dict[str, Any]
test_connection(connection_params: Dict[str, str], logger=None) -> Dict[str, Any]
```

- `NOTIFICATION_PROVIDER`: `telegram` (по умолчанию, если отсутствует) или `vk`, регистр нормализуется. Неизвестный провайдер вызывает `ValueError`; автоматической смены канала нет. Для сообщений доступны строки и словари с шаблоном/данными; провайдеры формируют текст, а не обещают единый интерфейс медиа.
- `connect()` в текущих реализациях валидирует локальные параметры и выставляет признак подключения; сеть на доставке вызывают конкретные реализации. `test_connection()` идёт через `_establish_connection()`: **это не офлайн-проверка** без подмены.
- Telegram ограничивает длину текста и повторяет некоторые временные HTTP/сетевые ошибки. VK отличает ошибки уровня API от HTTP и повторяет временные коды. Успех транспорта не означает прочтение сообщения; повтор при неопределённом исходе не гарантирует отсутствие дубля.
- Пакет возвращает результаты отдельных сообщений; сверяйте частичный успех и ошибку каждого элемента. Каналы не гарантируют побочные эффекты, если передан подменённый transport.
- Для офлайн-проверки подменяйте `requests`/методы провайдера и sleep. Не запускайте ручной `run_vk_notification_interface_smoke.py` с реальными получателями; флаг режима общего runner не заменяет заглушку. Секреты и ответы с идентификаторами не помещайте в логи или примеры.

Настройки окружения и запуск: [DOC-02](../../../../docs/documentation-sync/02-runtime-and-deployment.md). Зависимость HTTP: [requirements.txt](../requirements.txt).

**Опора:** [interface.py](../interface.py), [base_notifier.py](../core/base_notifier.py), [telegram_notifier.py](../implementations/telegram_notifier.py), [vk_notifier.py](../implementations/vk_notifier.py), [test_interface.py](../tests/test_interface.py), [test_vk_notifier.py](../tests/test_vk_notifier.py), [test_telegram_notifier.py](../tests/test_telegram_notifier.py).
