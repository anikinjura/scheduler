# `BaseParser._cleanup_lock_files`

Удаляет Lock-файлы браузера после завершения процессов.

```python
_cleanup_lock_files(self, user_data_dir: str, profile_directory: str='Default') -> None
```

Источник: [BaseParser._cleanup_lock_files](../../core/base_parser.py#L1129-L1179).

- Очистка использует заданный runtime user-data-dir и профиль, а не произвольное удаление рабочих данных. Сверяйте область очистки по коду и не запускайте на открытом рабочем профиле.

См. [указатель класса](README.md).
