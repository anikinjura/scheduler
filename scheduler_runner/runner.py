"""
Основной модуль планировщика задач.

Этот модуль является точкой входа для системы планирования и выполнения задач.
Запускается Windows Task Scheduler с параметрами командной строки для фильтрации
и выполнения задач по расписанию или принудительно.

Пример запуска:
    pythonw runner.py --user operator
    pythonw runner.py --user admin --task BackupDB --detailed_logs

Модуль выполняет следующие функции:
    - Парсинг аргументов командной строки
    - Загрузка и фильтрация конфигурации задач (task)
        1. В каждом домене (например, cameras, system) в файлах /tasks/домен/config/scripts/*_config.py формируется список задач SCHEDULE (или TASK_SCHEDULE).
        2. Эти списки объединяются в соответствующем /tasks/домен/config/*_schedule.py, экспортируя общий список задач домена.
        3. Глобальный список задач SCHEDULE формируется в schedule_config.py через функцию _discover_task_configs(), которая импортирует все доменные расписания.
        4. В ядре (runner.py) задачи фильтруются по пользователю и имени, и передаются в функцию execute_task для запуска.
    - Проверка расписания выполнения
    - Запуск задач в подпроцессах с контролем окружения
    - Логирование результатов выполнения

Author: anikinjura
"""
__version__ = '0.0.2'

import argparse
import sys
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Any

try:
    from scheduler_runner.schedule_config import SCHEDULE, get_task_env
    from scheduler_runner.utils.logging import configure_logger
    from scheduler_runner.utils.timing import should_run_now
    from scheduler_runner.utils.subprocess import run_subprocess
    from config.base_config import PATH_CONFIG
except ImportError as e:
    print(f"Критическая ошибка импорта: {e}")
    print("Проверьте структуру проекта и наличие всех модулей")
    sys.exit(3)


def parse_arguments() -> argparse.Namespace:
    """
    Парсит аргументы командной строки для планировщика задач.
    
    Функция создает парсер аргументов командной строки с поддержкой следующих параметров:
    - --user: обязательный параметр для указания системного пользователя
    - --task: опциональный параметр для принудительного запуска конкретной задачи
    - --detailed_logs: флаг включения детального логирования на уровне DEBUG
    - --current-time: фиктивное текущее время для проверки расписания в формате 'YYYY-MM-DD HH:MM:SS'
    
    Returns:
        argparse.Namespace: объект с распарсенными аргументами командной строки
        
    Raises:
        SystemExit: если переданы некорректные аргументы или отсутствует --user
        
    Example:
        >>> args = parse_arguments()
        >>> print(args.user)
        'operator'
        >>> print(args.task)
        None
        >>> print(args.detailed_logs)
        False
        >>> print(args.current_time)
        None
    """
    parser = argparse.ArgumentParser(
        description="Планировщик выполнения задач по расписанию",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Примеры использования:
  %(prog)s --user operator                    # Запуск всех задач пользователя operator по расписанию
  %(prog)s --user admin --task BackupDB       # Принудительный запуск конкретной задачи BackupDB
  %(prog)s --user operator --detailed_logs    # Запуск с детальным логированием (DEBUG)
  %(prog)s --user operator --current-time "2025-06-15 12:30:00"  # Запуск с фиктивным временем
        """
    )
    
    parser.add_argument(
        '--user', 
        required=True, 
        help='Имя системного пользователя для фильтрации задач'
    )
    
    parser.add_argument(
        '--task', 
        help='Имя конкретной задачи для принудительного запуска (игнорирует расписание)'
    )
    
    parser.add_argument(
        '--detailed_logs', 
        action='store_true', 
        help='Включить детальное логирование на уровне DEBUG'
    )
    
    parser.add_argument(
        '--current-time',
        help='Фиктивное текущее время для проверки расписания в формате "YYYY-MM-DD HH:MM:SS"'
    )
    
    return parser.parse_args()


def filter_tasks(all_tasks: List[Dict[str, Any]], user: str, task_name: str | None = None) -> List[Dict[str, Any]]:
    """
    Фильтрует список задач по пользователю и опционально по имени задачи.
    
    Функция выполняет двухэтапную фильтрацию:
    1. Сначала отбирает все задачи для указанного пользователя
    2. Если указано имя задачи, дополнительно фильтрует по этому критерию
    
    Args:
        all_tasks: полный список задач из конфигурации планировщика
        user: имя пользователя для фильтрации задач
        task_name: опциональное имя конкретной задачи для дополнительной фильтрации
        
    Returns:
        List[Dict[str, Any]]: отфильтрованный список задач, соответствующих критериям
        
    Example:
        >>> tasks = [
        ...     {'name': 'backup', 'user': 'admin'},
        ...     {'name': 'cleanup', 'user': 'operator'},
        ...     {'name': 'monitor', 'user': 'operator'}
        ... ]
        >>> filtered = filter_tasks(tasks, 'operator')
        >>> len(filtered)
        2
        >>> filtered = filter_tasks(tasks, 'operator', 'cleanup')
        >>> len(filtered)
        1
    """
    # Приводим имя пользователя к нижнему регистру для унификации
    user_lower = user.lower()

    # Первый этап: фильтрация по пользователю (без учета регистра)
    user_tasks = [task for task in all_tasks if str(task.get('user', '')).lower() == user_lower]
    
    # Второй этап: дополнительная фильтрация по имени задачи (если задача указана, приводим её к нижнему регистру)
    if task_name:
        task_name_lower = task_name.lower()
        user_tasks = [task for task in user_tasks if str(task.get('name', '')).lower() == task_name_lower]
    
    return user_tasks

def sort_tasks_by_time(tasks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Сортирует задачи в порядке возрастания по полю 'time'.
    Если time отсутствует или некорректен, считается 0 минут.
    """    
    def _get_time(task: Dict[str, Any]) -> int:
        t = task.get('time')
        if isinstance(t, str) and ':' in t:
            try:
                h, m = map(int, t.split(':', 1))
                return h * 60 + m
            except ValueError:
                return 0
        return 0
    return sorted(tasks, key=_get_time)

def execute_task(task: Dict[str, Any], logger, force_run: bool = False, detailed_logs: bool = False, current_time: datetime = None) -> bool:
    """
    Выполняет отдельную задачу с проверкой расписания и контролем процесса.
    
    Функция выполняет следующие операции:
    1. Проверяет расписание выполнения (если не принудительный запуск)
    2. Определяет модуль/скрипт для запуска
    3. Подготавливает параметры запуска и переменные окружения
    4. Запускает задачу в подпроцессе с контролем времени выполнения
    5. Логирует результат выполнения
    
    Args:
        task: словарь с конфигурацией задачи, содержащий поля:
            - name: имя задачи
            - module/script: модуль или скрипт для запуска
            - args: список аргументов командной строки
            - timeout: максимальное время выполнения в секундах
            - schedule: конфигурация расписания
        logger: настроенный логгер для записи событий выполнения
        force_run: флаг принудительного запуска без проверки расписания
        detailed_logs: флаг передачи детализированного логирования в подпроцесс
        current_time: фиктивное время для проверки расписания (если не указано, используется datetime.now())

    Returns:
        bool | None: True — задача выполнена успешно, False — ошибка,
        None — задача пропущена: сейчас не ее время по расписанию (это не ошибка)

    Raises:
        ValueError: если конфигурация расписания задачи некорректна
        
    Example:
        >>> task = {
        ...     'name': 'backup_db',
        ...     'module': 'backup_script',
        ...     'args': ['--full'],
        ...     'timeout': 300,
        ...     'schedule': 'daily',
        ...     'time': '02:00'
        ... }
        >>> success = execute_task(task, logger, force_run=True)
        >>> print(success)
        True
    """
    task_name = task.get('name', 'Unknown')
    schedule_type = task.get('schedule')

    # Определяем, нужно ли запускать задачу
    if force_run:
        should_run = True
        logger.info(f"Старт задачи '{task_name}' (force_run={force_run})")
    else:
        # Используем фиктивное время, если оно задано, иначе текущее время
        check_time = current_time if current_time is not None else datetime.now()
        try:
            should_run = should_run_now(task, check_time)
        except ValueError as e:
            logger.error(f"Ошибка в конфиге расписания '{task_name}': {e}")
            return False
        except Exception as e:
            logger.error(f"Ошибка проверки расписания '{task_name}': {e}")
            return False
        if not should_run:
            logger.info(f"Задача '{task_name}' не должна запускаться сейчас по расписанию")
            # Пропуск — не ошибка: иначе runner почти каждый час завершается с кодом 1, и в Планировщике Windows
            # реальный сбой не отличить от «не время» (у пользователя обычно одна задача в час из нескольких)
            return None
        # логируем старт
        logger.info(f"Старт задачи '{task_name}' (force_run={force_run})")
    
    # Определяем модуль для запуска (приоритет: module > script > name)
    script_module = task.get('module') or task.get('script') or task_name
    
    # Подготавливаем параметры запуска
    args_list = list(task.get('args', []))  # Копируем список аргументов, чтобы не менять оригинал
    # Если detailed_logs=True и '--detailed_logs' ещё не передан, добавляем его к аргументам подпроцесса
    if detailed_logs and '--detailed_logs' not in args_list:
        args_list.append('--detailed_logs')
    
    # Если задано фиктивное время и это поддерживаемый скрипт, добавляем аргумент --current-time
    if current_time is not None:
        # Проверяем, является ли задача VideoMonitorScript, который поддерживает --current-time
        module_path = task.get('module', '')
        if 'VideoMonitorScript' in module_path and '--current-time' not in args_list:
            # Используем формат времени с 'T' между датой и временем, чтобы избежать проблем с пробелами в аргументах
            time_str = current_time.strftime('%Y-%m-%dT%H:%M:%S')
            # Добавляем аргумент как единое целое
            args_list.extend(['--current-time', time_str])

    env_vars = get_task_env(task)
    timeout_seconds = task.get('timeout', 60)

    # Получаем путь к директории задач
    working_directory = str(PATH_CONFIG['TASKS_ROOT'])

    # Логируем параметры запуска
    logger.info(f"Запуск модуля '{script_module}' с аргументами: {args_list}")
    if logger.isEnabledFor(10):  # DEBUG level
        logger.debug(f"Переменные окружения: {list(env_vars.keys())}")
        logger.debug(f"Рабочая директория: {working_directory}")
        logger.debug(f"Таймаут: {timeout_seconds} сек")
    
    # Выполняем задачу в подпроцессе
    try:
        # Используем фиктивное время для генерации временного окна, если оно задано
        now = current_time if current_time is not None else datetime.now()
        if schedule_type in ('daily', 'hourly'):
            window = now.strftime('%Y-%m-%d_%H')
        else:
            window = now.strftime('%Y-%m-%d_%H-%M')

        success = run_subprocess(
            script_name=script_module,
            args=args_list,
            env=env_vars,
            logger=logger,
            timeout=timeout_seconds,
            working_dir=working_directory,
            schedule_type=schedule_type,
            window=window,
            no_timeout_control=task.get('no_timeout_control', False)
        )
    except Exception as e:
        logger.exception(f"Ошибка при запуске подпроцесса для '{task_name}': {e}")
        return False
    
    # Логируем результат
    if success:
        logger.info(f"Задача '{task_name}' успешно завершена")
        return True
    else:
        logger.error(f"Задача '{task_name}' завершилась с ошибкой")
        return False


def main() -> None:
    """
    Основная функция приложения - точка входа планировщика задач.
    
    Функция выполняет полный цикл работы планировщика:
    1. Парсит аргументы командной строки
    2. Фильтрует задачи по пользователю и имени
    3. Проверяет наличие задач для выполнения
    4. Запускает каждую задачу с индивидуальным логированием
    5. Подсчитывает статистику выполнения
    6. Устанавливает код завершения процесса
    
    Exit Codes:
        0: все задачи выполнены успешно
        1: одна или несколько задач завершились с ошибкой
        2: выполнение прервано пользователем (Ctrl+C)
        3: критическая ошибка приложения
        
    Raises:
        KeyboardInterrupt: при прерывании выполнения пользователем
        Exception: при критических ошибках приложения
        
    Example:
        При запуске с аргументами --user operator --detailed_logs:
        1. Загружает все задачи для пользователя 'operator'
        2. Проверяет расписание каждой задачи
        3. Запускает задачи с детальным логированием
        4. Выводит итоговую статистику
    """
    try:
        # Парсим аргументы командной строки
        args = parse_arguments()

        # Преобразуем строку времени в объект datetime
        current_time = None
        if args.current_time:
            try:
                from datetime import datetime
                current_time = datetime.strptime(args.current_time, "%Y-%m-%d %H:%M:%S")
                print(f"Используется фиктивное время: {current_time}")
            except ValueError:
                print(f"Неверный формат времени '{args.current_time}'. Ожидается формат 'YYYY-MM-DD HH:MM:SS'")
                sys.exit(3)

        # Проверяем доступность конфигурации
        if not SCHEDULE:
            print("Конфигурация расписания пуста или не загружена")
            sys.exit(3)

        # Фильтруем задачи по пользователю и имени задачи            
        tasks_to_run = filter_tasks(SCHEDULE, args.user, args.task)
        # Explicit targets only. Never append registered operations to the hourly group.
        if args.user.lower() == "operator" and args.task in (
                "RegisteredCameraCollect", "RegisteredCameraSend", "RegisteredHealthCollect", "RegisteredHealthSend",
                "RegisteredEdgeCatchUp", "WebDAVShadowCopy"):
            if args.task == "WebDAVShadowCopy":
                from scheduler_runner.tasks.cameras.webdav_copy import runner_task
            elif args.task.startswith("RegisteredCamera"):
                from scheduler_runner.tasks.cameras.registered_camera import runner_task
            elif args.task == "RegisteredEdgeCatchUp":
                from scheduler_runner.tasks.edge_capture.registered import runner_task
            else:
                from scheduler_runner.tasks.system.health_agent import runner_task
            task = runner_task(args.task)
            if task is None:
                print("WebDAV disabled" if args.task == "WebDAVShadowCopy" else "Registration disabled")
                sys.exit(0)
            tasks_to_run = [task]
        
        # Сортируем задачи по возрастанию времени выполнения
        tasks_to_run = sort_tasks_by_time(tasks_to_run)

        # Проверяем наличие задач для выполнения
        if not tasks_to_run:
            if args.task:
                print(f"Задача '{args.task}' для пользователя '{args.user}' не найдена")
            else:
                print(f"Нет задач для пользователя '{args.user}'")
            sys.exit(2)
        
        # Выводим информацию о найденных задачах
        task_count = len(tasks_to_run)
        print(f"Найдено {task_count} задач(и) для выполнения")

        # Инициализируем счетчики успешных, пропущенных по расписанию и неудачных выполнений
        successful_tasks = 0
        skipped_tasks = 0
        failed_tasks = 0

        # Выполняем каждую задачу
        for task in tasks_to_run:
            # Настраиваем индивидуальный логгер для каждой задачи
            try:
                logger = configure_logger(
                    user=args.user,
                    task_name=task.get('name'),
                    detailed=args.detailed_logs
                )
            except Exception as e:
                print(f"Ошибка настройки логгера для задачи {task.get('name', 'Unknown')}: {e}")
                failed_tasks += 1
                continue
            
            try:
                # Выполняем задачу с возможностью передачи фиктивного времени
                result = execute_task(task, logger, force_run=bool(args.task), detailed_logs=args.detailed_logs, current_time=current_time)
                if result is None:
                    skipped_tasks += 1
                elif result:
                    successful_tasks += 1
                else:
                    failed_tasks += 1
            except Exception as e:
                # Логируем неожиданные ошибки выполнения
                task_name = task.get('name', 'Unknown')
                logger.exception(f"Неожиданная ошибка при выполнении задачи '{task_name}': {e}")
                failed_tasks += 1
        
        # Выводим итоговую статистику
        print(f"Выполнение завершено: {successful_tasks} успешно, {skipped_tasks} пропущено по расписанию, "
              f"{failed_tasks} с ошибками")

        # Код завершения: 1 — только при реальных ошибках (пропуск по расписанию ошибкой не считается)
        if failed_tasks > 0:
            sys.exit(1)
        sys.exit(0)

    except KeyboardInterrupt:
        print("Выполнение прервано пользователем")
        sys.exit(2)
        
    except Exception as e:
        print(f"Критическая ошибка: {e}")
        sys.exit(3)


if __name__ == '__main__':
    main()