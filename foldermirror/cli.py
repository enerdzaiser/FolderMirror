"""Командная строка FolderMirror."""

from __future__ import annotations

import argparse
import logging
import logging.handlers
import os
import sys
import webbrowser
from pathlib import Path

from . import __version__
from .api import DiskApiError, YandexDiskClient
from .config import (
    DEFAULT_CONFIG_PATH,
    Config,
    ConfigError,
    FolderMapping,
    load_config,
    resolve_path,
    save_config,
)
from .oauth import (
    APP_NEW_API_URL,
    APP_NEW_AUTH_URL,
    OAuthError,
    authorize_via_localhost,
    build_implicit_url,
    callback_redirect_uri,
)
from .state import StateStore
from .sync import SyncEngine
from .watcher import FolderMirrorService

log = logging.getLogger("foldermirror")


def setup_logging(config_path: Path, verbose: bool = False, log_file: str | None = None) -> None:
    root = logging.getLogger("foldermirror")
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    root.handlers.clear()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    root.addHandler(console)

    if log_file is None:
        try:
            cfg_data_path = config_path
            if cfg_data_path.exists():
                log_name = load_config(cfg_data_path).log_file
            else:
                log_name = "foldermirror.log"
        except ConfigError:
            log_name = "foldermirror.log"
        log_file = str(resolve_path(log_name, config_path.parent))
    try:
        target = Path(log_file)
        target.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(
            target, maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8"
        )
        fh.setFormatter(fmt)
        root.addHandler(fh)
    except OSError as exc:
        root.warning("Не удалось открыть лог-файл %s: %s", log_file, exc)


def _build_engine(cfg: Config, config_path: Path):
    if not cfg.folders:
        raise ConfigError(
            "В конфиге не указано ни одной папки. Добавьте её: python main.py add <путь>"
        )
    token = cfg.effective_token()
    if not token:
        raise ConfigError(
            "Не задан OAuth-токен Яндекс Диска. Укажите его в config.json (поле token) "
            "или в переменной окружения YANDEX_DISK_TOKEN."
        )
    client = YandexDiskClient(token)
    state_path = resolve_path(cfg.state_file, config_path.parent)
    state = StateStore(state_path)
    engine = SyncEngine(cfg, client, state)
    return engine, state, client


# ---------- команды ----------
def cmd_init(args: argparse.Namespace) -> int:
    path = Path(args.config)
    if path.exists() and not args.force:
        print(f"Конфиг уже существует: {path} (используйте --force для перезаписи)")
        return 1
    token = args.token or ""
    if not token and path.exists():
        try:
            token = load_config(path).token
        except ConfigError:
            pass
    cfg = Config(token=token)
    path.parent.mkdir(parents=True, exist_ok=True)
    save_config(cfg, path)
    print(f"Создан конфиг: {path}")
    print("Дальше:")
    print("  1. Укажите OAuth-токен: python main.py init --token <TOKEN> --force")
    print("     (или задайте переменную окружения YANDEX_DISK_TOKEN)")
    print("  2. Добавьте папки: python main.py add E:\\МояПапка")
    print("  3. Запустите синхронизацию: python main.py sync")
    return 0


def cmd_add(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path) if path.exists() else Config()
    local = Path(os.path.abspath(os.path.expanduser(args.local)))
    if not local.is_dir():
        print(f"Ошибка: папка не найдена: {local}")
        return 1
    remote = (args.remote or local.name).strip().strip("/")
    for m in cfg.folders:
        if os.path.normcase(os.path.abspath(m.local)) == os.path.normcase(str(local)):
            if m.remote.strip("/") == remote:
                print("Такая папка уже добавлена.")
                return 0
    cfg.folders.append(FolderMapping(local=str(local), remote=remote))
    save_config(cfg, path)
    print(f"Добавлено: {local}  ->  {cfg.remote_for(cfg.folders[-1])}")
    return 0


def cmd_remove(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path)
    needle = os.path.normcase(os.path.abspath(os.path.expanduser(args.target)))
    kept = [
        m for m in cfg.folders
        if os.path.normcase(os.path.abspath(os.path.expanduser(m.local))) != needle
        and m.remote.strip("/").lower() != args.target.strip("/").lower()
    ]
    if len(kept) == len(cfg.folders):
        print(f"Не найдено в конфиге: {args.target}")
        return 1
    cfg.folders = kept
    save_config(cfg, path)
    print(f"Удалено из конфига: {args.target}")
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    cfg = load_config(Path(args.config))
    print(f"Конфиг: {Path(args.config)}")
    print(f"Токен: {'задан' if cfg.effective_token() else 'НЕ ЗАДАН'}")
    print(f"Корень на Диске: {cfg.remote_root_clean()}")
    print(f"Политика конфликтов: {cfg.conflict_policy}, удаления: {cfg.sync_deletions}")
    print(f"Потоки: до {cfg.parallel_workers} "
          f"(адаптивно: {'да' if cfg.adaptive_threads else 'нет'})")
    print("Папки:")
    for i, m in enumerate(cfg.folders, 1):
        exists = "" if Path(os.path.expanduser(m.local)).is_dir() else "  [НЕТ ЛОКАЛЬНО!]"
        print(f"  {i}. {m.local}  ->  {cfg.remote_for(m)}{exists}")
    return 0


def cmd_check(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path)
    _engine, state, client = _build_engine(cfg, path)
    try:
        info = client.get_disk_info()
        user = (info.get("user") or {}).get("login", "?")
        total = float(info.get("total_space") or 0) / 1024 ** 3
        used = float(info.get("used_space") or 0) / 1024 ** 3
        print(f"Подключение успешно. Пользователь: {user}")
        print(f"Место на Диске: занято {used:.2f} ГБ из {total:.2f} ГБ")
        root = cfg.remote_root_clean()
        meta = client.get_meta(root)
        print(f"Папка {root}: {'существует' if meta else 'будет создана при синхронизации'}")
        return 0
    except (DiskApiError, OSError, ValueError) as exc:
        print(f"Ошибка проверки: {exc}")
        return 1
    finally:
        state.close()


def cmd_once(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path)
    engine, state, _ = _build_engine(cfg, path)
    service = FolderMirrorService(cfg, engine)
    try:
        service.sync_once()
        return 0
    finally:
        state.close()


def cmd_sync(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path)
    engine, state, _ = _build_engine(cfg, path)
    service = FolderMirrorService(cfg, engine)
    try:
        service.run_forever()
    except KeyboardInterrupt:
        log.info("Остановлено пользователем")
    finally:
        service.stop()
        state.close()
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    path = Path(args.config)
    cfg = load_config(path)
    state_path = resolve_path(cfg.state_file, path.parent)
    if not state_path.exists():
        print("Состояние ещё не создано — синхронизация не запускалась.")
        return 0
    state = StateStore(state_path)
    try:
        for m in cfg.folders:
            key = SyncEngine.mapping_key(m)
            st = state.stats(key)
            print(f"{m.local} -> {cfg.remote_for(m)}")
            print(f"  файлов в состоянии: {st['files']}, объём: {st['bytes'] / 1024:.1f} КБ")
    finally:
        state.close()
    return 0


def _ask(prompt: str) -> str:
    return input(prompt).strip().strip('"').strip("'")


def _save_token(config_path: Path, token: str) -> None:
    if config_path.exists():
        cfg = load_config(config_path)
        cfg.token = token
        save_config(cfg, config_path)
    else:
        config_path.parent.mkdir(parents=True, exist_ok=True)
        save_config(Config(token=token), config_path)


def _verify_and_save_token(config_path: Path, token: str) -> int:
    token = token.strip()
    if not token:
        print("Токен не введён.")
        return 1
    try:
        info = YandexDiskClient(token).get_disk_info()
    except (DiskApiError, OSError, ValueError) as exc:
        print(f"Токен не подошёл: {exc}")
        return 1
    _save_token(config_path, token)
    login = (info.get("user") or {}).get("login", "?")
    total = float(info.get("total_space") or 0) / 1024 ** 3
    used = float(info.get("used_space") or 0) / 1024 ** 3
    print(f"Готово! Токен сохранён в {config_path}")
    print(f"Аккаунт: {login}. Место на Диске: занято {used:.2f} ГБ из {total:.2f} ГБ.")
    return 0


def cmd_auth(args: argparse.Namespace) -> int:
    """Мастер получения OAuth-токена через браузер по умолчанию."""
    path = Path(args.config)
    print("=" * 60)
    print("  Мастер авторизации Яндекс Диска")
    print("=" * 60)
    print("Как создать приложение в Яндекс OAuth:")
    print("  1. Автоматически (рекомендуется): тип «Для авторизации пользователей»,")
    print("     платформа «Веб-сервисы». Нужен только ClientID — токен программа")
    print("     получит сама через локальный callback.")
    print("  2. Приложение «Для доступа к API или отладки»: токен копируется")
    print("     со страницы вручную.")
    print("  3. У меня уже есть токен — просто вставить его.")
    mode = _ask("Выберите вариант [1]: ") or "1"

    if mode == "3":
        return _verify_and_save_token(path, _ask("Вставьте токен: "))

    if mode == "2":
        print()
        print("Сейчас откроется страница создания приложения.")
        print("Выберите тип «Для доступа к API или отладки», заполните название и почту,")
        print("в «Доступ к данным» добавьте: cloud_api:disk.read, cloud_api:disk.write,")
        print("cloud_api:disk.info. Нажмите «Создать приложение» и скопируйте ClientID.")
        try:
            webbrowser.open(APP_NEW_API_URL)
        except Exception as exc:  # noqa: BLE001
            print(f"Не удалось открыть браузер: {exc}")
        print(f"Страница: {APP_NEW_API_URL}")
        client_id = _ask("ClientID приложения (Enter — вставить токен без ссылки): ")
        if client_id:
            url = build_implicit_url(client_id)
            print("Открываю страницу подтверждения доступа в браузере по умолчанию...")
            try:
                webbrowser.open(url)
            except Exception as exc:  # noqa: BLE001
                print(f"Не удалось открыть браузер: {exc}")
            print("Если браузер не открылся, перейдите вручную:")
            print(url)
            print("После нажатия «Разрешить» скопируйте токен со страницы.")
        token = _ask("Вставьте токен: ")
        return _verify_and_save_token(path, token)

    # Вариант 1: PKCE + локальный callback
    print()
    print("Сейчас откроется страница создания приложения. Заполните:")
    print("  • Название вашего сервиса — любое (например, FolderMirror)")
    print("  • Контактная почта — ваша почта")
    print("  • Нажмите «Продолжить»")
    print("  • Платформы: «Веб-сервисы», Redirect URI:")
    print(f"      {callback_redirect_uri()}")
    print("  • Доступ к данным (начните вводить cloud_api:disk и выберите):")
    print("      cloud_api:disk.read, cloud_api:disk.write, cloud_api:disk.info")
    print("  • Завершите создание и скопируйте ClientID со страницы приложения.")
    try:
        webbrowser.open(APP_NEW_AUTH_URL)
    except Exception as exc:  # noqa: BLE001
        print(f"Не удалось открыть браузер: {exc}")
    print(f"Страница: {APP_NEW_AUTH_URL}")
    client_id = _ask("Вставьте ClientID приложения: ")
    if not client_id:
        print("ClientID не введён.")
        return 1
    try:
        data = authorize_via_localhost(
            client_id,
            timeout=float(args.auth_timeout),
            open_browser=webbrowser.open,
            print_fn=print,
        )
    except OAuthError as exc:
        print(f"Ошибка авторизации: {exc}")
        print("Подсказка: проверьте тип приложения («Для авторизации пользователей»),")
        print(f"Redirect URI ({callback_redirect_uri()}) и права cloud_api:disk.*.")
        print("Можно повторить с вариантом 2 (приложение «Для доступа к API»).")
        return 1
    token = str(data.get("access_token", ""))
    return _verify_and_save_token(path, token)


def interactive_menu(config_path: Path) -> int:
    """Простое меню для запуска exe двойным щелчком."""
    setup_logging(config_path)
    print("=" * 60)
    print("  FolderMirror — синхронизация папок с Яндекс Диском")
    print("=" * 60)
    while True:
        cfg = None
        try:
            cfg = load_config(config_path)
        except ConfigError:
            pass
        token_ok = bool(cfg and cfg.effective_token())

        print()
        if cfg is None:
            print(f"Статус: конфиг не создан ({config_path})")
        else:
            print(f"Статус: папок — {len(cfg.folders)}, токен — "
                  f"{'задан' if token_ok else 'НЕ ЗАДАН'}")
        print("  1. Запустить синхронизацию (работает до Ctrl+C)")
        print("  2. Синхронизировать один раз")
        print("  3. Добавить папку")
        print("  4. Убрать папку из синхронизации")
        print("  5. Получить токен через браузер (мастер авторизации)")
        print("  6. Задать / сменить токен вручную")
        print("  7. Проверить подключение")
        print("  8. Показать настройки и папки")
        print("  9. Выход")
        try:
            choice = input("Выберите действие [1-9]: ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return 0
        if choice in ("", "9"):
            return 0

        ns = argparse.Namespace(config=str(config_path), verbose=False, log_file=None,
                                force=False, token="", auth_timeout=300.0)
        try:
            if choice == "1":
                if not config_path.exists():
                    print("Сначала добавьте папку (пункт 3) и задайте токен (пункты 5-6).")
                    continue
                cmd_sync(ns)
            elif choice == "2":
                if not config_path.exists():
                    print("Сначала добавьте папку (пункт 3) и задайте токен (пункты 5-6).")
                    continue
                cmd_once(ns)
            elif choice == "3":
                local = _ask("Путь к папке: ")
                if not local:
                    continue
                remote = _ask("Имя папки на Диске (Enter — как локальное имя): ")
                ns.local, ns.remote = local, remote
                cmd_add(ns)
            elif choice == "4":
                target = _ask("Локальный путь или имя папки на Диске: ")
                if target:
                    ns.target = target
                    cmd_remove(ns)
            elif choice == "5":
                cmd_auth(ns)
            elif choice == "6":
                token = _ask("OAuth-токен Яндекс Диска: ")
                if not token:
                    continue
                if config_path.exists():
                    existing = load_config(config_path)
                    existing.token = token
                    save_config(existing, config_path)
                    print("Токен сохранён.")
                else:
                    cfg_new = Config(token=token)
                    config_path.parent.mkdir(parents=True, exist_ok=True)
                    save_config(cfg_new, config_path)
                    print("Конфиг создан, токен сохранён.")
            elif choice == "7":
                if not config_path.exists():
                    print("Сначала добавьте папку (пункт 3) и задайте токен (пункты 5-6).")
                    continue
                cmd_check(ns)
            elif choice == "8":
                if not config_path.exists():
                    print("Конфиг ещё не создан.")
                    continue
                cmd_list(ns)
            else:
                print("Неизвестный пункт меню.")
        except ConfigError as exc:
            print(f"Ошибка: {exc}")
        except (DiskApiError, OSError) as exc:
            print(f"Ошибка: {exc}")
        except KeyboardInterrupt:
            print("\nОстановлено.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="foldermirror",
        description="Двусторонняя синхронизация выбранных папок с Яндекс Диском.",
    )
    parser.add_argument("--version", action="version", version=f"FolderMirror {__version__}")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH),
                        help=f"путь к config.json (по умолчанию {DEFAULT_CONFIG_PATH})")
    parser.add_argument("-v", "--verbose", action="store_true", help="подробный лог")
    parser.add_argument("--log-file", default=None, help="переопределить файл лога")
    sub = parser.add_subparsers(dest="command")

    p = sub.add_parser("init", help="создать config.json")
    p.add_argument("--token", default="", help="OAuth-токен Яндекс Диска")
    p.add_argument("--force", action="store_true", help="перезаписать существующий конфиг")
    p.set_defaults(func=cmd_init)

    p = sub.add_parser("add", help="добавить локальную папку в синхронизацию")
    p.add_argument("local", help="путь к локальной папке")
    p.add_argument("--remote", default="", help="имя папки внутри remote_root (по умолчанию имя локальной)")
    p.set_defaults(func=cmd_add)

    p = sub.add_parser("remove", help="убрать папку из синхронизации")
    p.add_argument("target", help="локальный путь или имя папки на Диске")
    p.set_defaults(func=cmd_remove)

    p = sub.add_parser("auth", help="мастер получения OAuth-токена через браузер")
    p.add_argument("--auth-timeout", type=float, default=300.0,
                   help="сколько секунд ждать подтверждения в браузере (по умолчанию 300)")
    p.set_defaults(func=cmd_auth)

    p = sub.add_parser("list", help="показать настройки и список папок")
    p.set_defaults(func=cmd_list)

    p = sub.add_parser("check", help="проверить токен и доступ к Диску")
    p.set_defaults(func=cmd_check)

    p = sub.add_parser("once", help="выполнить один проход синхронизации и выйти")
    p.set_defaults(func=cmd_once)

    p = sub.add_parser("sync", help="запустить постоянную синхронизацию")
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("status", help="показать статистику состояния")
    p.set_defaults(func=cmd_status)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = Path(args.config)
    if not getattr(args, "command", None):
        return interactive_menu(config_path)

    setup_logging(config_path, verbose=args.verbose, log_file=args.log_file)

    try:
        return int(args.func(args) or 0)
    except ConfigError as exc:
        log.error("%s", exc)
        return 2
    except (DiskApiError, OSError) as exc:
        log.error("Ошибка: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
