# `BaseParser._get_default_browser_user_data_dir`

Возвращает путь к пользовательским данным браузера для указанного пользователя.

```python
_get_default_browser_user_data_dir(self, username: Optional[str]=None) -> str
```

Источник: [BaseParser._get_default_browser_user_data_dir](../../core/base_parser.py#L1302-L1324).

- Путь настоящего профиля и runtime-путь не одно и то же: режимы runtime выбирают _resolve_edge_runtime_user_data_dir и _resolve_edge_runtime_profile_directory.

См. [указатель класса](README.md).
