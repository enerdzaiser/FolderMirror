"""Графический интерфейс FolderMirror (tkinter + системный трей pystray)."""

from __future__ import annotations

import argparse
import ctypes
import logging
import logging.handlers
import os
import queue
import sys
import threading
import time
import webbrowser
from pathlib import Path
from typing import Any, Callable

import tkinter as tk
from tkinter import filedialog, messagebox, ttk

from . import __version__
from .api import YandexDiskClient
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
    REQUESTED_SCOPES,
    OAuthError,
    authorize_via_localhost,
    build_implicit_url,
    callback_redirect_uri,
)
from .state import StateStore
from .status import StatusSnapshot, build_status_view
from .sync import SyncEngine
from .watcher import FolderMirrorService

logger = logging.getLogger("foldermirror")

OAUTH_SITE_URL = "https://oauth.yandex.ru/"


# ======================================================================
#  Логирование в GUI
# ======================================================================
class _QueueLogHandler(logging.Handler):
    def __init__(self, ui_queue: "queue.Queue[tuple]"):
        super().__init__()
        self.ui_queue = ui_queue
        self.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.ui_queue.put(("log", self.format(record)))
        except Exception:  # noqa: BLE001
            pass


# ======================================================================
#  Контроллер фоновой синхронизации
# ======================================================================
class SyncController:
    def __init__(self, config_path: Path):
        self.config_path = config_path
        self._lock = threading.Lock()
        self._service: FolderMirrorService | None = None
        self._thread: threading.Thread | None = None
        self._state: StateStore | None = None

    @property
    def running(self) -> bool:
        t = self._thread
        return bool(t is not None and t.is_alive())

    def start(self, cfg: Config) -> None:
        self.stop()
        if self.running:
            raise RuntimeError(
                "Предыдущая синхронизация ещё останавливается. Повторите через несколько секунд."
            )
        token = cfg.effective_token()
        if not token:
            raise ConfigError("Не задан OAuth-токен Яндекс Диска")
        if not cfg.folders:
            raise ConfigError("Не выбрано ни одной папки для синхронизации")
        client = YandexDiskClient(token)
        state = StateStore(resolve_path(cfg.state_file, self.config_path.parent))
        engine = SyncEngine(cfg, client, state)
        service = FolderMirrorService(cfg, engine)
        service.status.update(
            phase="starting", activity="Запуск синхронизации",
            reason="подготовка к первой сверке", folder="",
            active_threads=0, target_threads=0, active_uploads=0,
            active_downloads=0, active_deletes=0,
        )
        thread = threading.Thread(
            target=self._run, args=(service, state), name="FolderMirrorSync", daemon=True
        )
        with self._lock:
            self._service = service
            self._state = state
            self._thread = thread
        thread.start()

    @staticmethod
    def _run(service: FolderMirrorService, state: StateStore) -> None:
        try:
            service.run_forever()
        except Exception as exc:  # noqa: BLE001
            logger.exception("Сбой цикла синхронизации")
            service.status.update(
                phase="error", activity="Сбой цикла синхронизации",
                reason=str(exc), active_threads=0, target_threads=0,
                active_uploads=0, active_downloads=0, active_deletes=0,
            )
        finally:
            try:
                state.close()
            except Exception:  # noqa: BLE001
                pass
            logger.info("Служба синхронизации остановлена")

    def status_snapshot(self) -> StatusSnapshot | None:
        with self._lock:
            service = self._service
        if service is None:
            return None
        return service.status.snapshot()

    def request_stop(self) -> None:
        """Быстро подать сигнал остановки (не блокирует интерфейс)."""
        with self._lock:
            service = self._service
        if service is not None:
            service.request_stop()

    def stop(self, join_timeout: float = 20.0) -> None:
        with self._lock:
            service, thread = self._service, self._thread
        if service is not None:
            service.stop()
        if thread is not None and thread.is_alive():
            thread.join(timeout=join_timeout)
        with self._lock:
            if thread is None or not thread.is_alive():
                self._service = None
                self._thread = None
                self._state = None

    def sync_now(self) -> bool:
        with self._lock:
            service = self._service
        if service is not None and self.running:
            service.request_reconcile_all()
            return True
        return False


# ======================================================================
#  Иконка трея
# ======================================================================
def make_tray_image(size: int = 64):
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    s = size / 64.0
    d.rounded_rectangle((2 * s, 2 * s, 62 * s, 62 * s), radius=14 * s, fill=(47, 111, 237, 255))
    white = (255, 255, 255, 255)
    # верхняя стрелка вправо
    d.rectangle((16 * s, 21 * s, 40 * s, 27 * s), fill=white)
    d.polygon([(38 * s, 14 * s), (53 * s, 24 * s), (38 * s, 34 * s)], fill=white)
    # нижняя стрелка влево
    d.rectangle((24 * s, 37 * s, 48 * s, 43 * s), fill=white)
    d.polygon([(26 * s, 30 * s), (11 * s, 40 * s), (26 * s, 50 * s)], fill=white)
    return img


# ======================================================================
#  Приложение
# ======================================================================
class FolderMirrorApp:
    def __init__(self, root: tk.Tk, config_path: Path):
        self.root = root
        self.config_path = Path(config_path)
        self.ui_queue: "queue.Queue[tuple]" = queue.Queue()
        self.controller = SyncController(self.config_path)
        self.tray_icon: Any = None
        self.tray_thread: threading.Thread | None = None
        self._closing = False
        self._last_running_ui: bool | None = None
        self._busy = False
        self._wizard_busy = False
        self._stopping = False
        self._stopped_by_user = False
        self._tray_hide_notified = False
        self._log_line_count = 0
        self._last_status_key: tuple | None = None
        self._last_snapshot: StatusSnapshot | None = None

        self.root.title(f"FolderMirror {__version__}")
        self.root.geometry("860x950")
        self.root.minsize(760, 720)
        self._icon_photo: Any = None
        self.startup_error = ""

        self._setup_logging()
        self.cfg: Config | None = None
        self.folders: list[FolderMapping] = []
        self._load_initial()
        if self.startup_error:
            self.logger.error("Ошибка чтения конфига: %s", self.startup_error)

        self.token_var = tk.StringVar(value=(self.cfg.effective_token() if self.cfg else ""))
        self.minimize_var = tk.BooleanVar(
            value=(self.cfg.minimize_on_start if self.cfg else True)
        )
        self.parallel_var = tk.StringVar(
            value=str(self.cfg.parallel_workers if self.cfg else Config().parallel_workers)
        )
        self.adaptive_var = tk.BooleanVar(
            value=(self.cfg.adaptive_threads if self.cfg else True)
        )
        self.show_token_var = tk.BooleanVar(value=False)

        self._build_ui()
        self._setup_tray()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(150, self._poll_queue)

        self._update_status_ui(force=True)
        self._update_onboarding_visibility()

        if self._is_configured() and self.cfg and self.cfg.minimize_on_start:
            self.root.withdraw()
            self._start_sync(minimize=True, startup=True)
        else:
            self.root.deiconify()
            if not self.token_var.get().strip():
                self.logger.info("Первый запуск: получите токен Яндекс Диска (см. инструкцию в окне)")

    # ---------- инициализация ----------
    def _load_initial(self) -> None:
        if not self.config_path.exists():
            return
        try:
            self.cfg = load_config(self.config_path)
            self.folders = list(self.cfg.folders)
        except ConfigError as exc:
            self.cfg = None
            self.startup_error = str(exc)
        else:
            self.startup_error = ""

    def _setup_logging(self) -> None:
        log_name = "foldermirror.log"
        try:
            if self.config_path.exists():
                log_name = load_config(self.config_path).log_file
        except ConfigError:
            pass
        target = resolve_path(log_name, self.config_path.parent)
        logger.setLevel(logging.INFO)
        logger.handlers.clear()
        logger.propagate = False
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            fh = logging.handlers.RotatingFileHandler(
                target, maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8"
            )
            fh.setFormatter(fmt)
            logger.addHandler(fh)
        except OSError:
            pass
        qh = _QueueLogHandler(self.ui_queue)
        logger.addHandler(qh)
        self.logger = logger

    # ---------- построение интерфейса ----------
    def _build_ui(self) -> None:
        style = ttk.Style()
        try:
            style.theme_use("vista")
        except tk.TclError:
            pass
        style.configure(".", font=("Segoe UI", 9))
        style.configure("Title.TLabel", font=("Segoe UI", 16, "bold"))
        style.configure("Sub.TLabel", foreground="#555555")
        style.configure("Section.TLabelframe.Label", font=("Segoe UI", 10, "bold"))
        style.configure("Accent.TButton", font=("Segoe UI", 10, "bold"), padding=(10, 5))

        container = ttk.Frame(self.root, padding=14)
        container.pack(fill="both", expand=True)
        self.container = container

        # Заголовок
        header = ttk.Frame(container)
        header.pack(fill="x")
        ttk.Label(header, text="FolderMirror", style="Title.TLabel").pack(side="left")
        self.status_label = ttk.Label(header, text="", font=("Segoe UI", 10, "bold"))
        self.status_label.pack(side="right")
        ttk.Label(
            container,
            text="Двусторонняя синхронизация выбранных папок с Яндекс Диском",
            style="Sub.TLabel",
        ).pack(anchor="w", pady=(0, 8))

        # Инструкция первого запуска (показывается, когда нет токена)
        self.onboarding = ttk.LabelFrame(
            container, text="Как получить токен (первый запуск)", padding=10
        )
        ob_text = (
            "1. Нажмите «Мастер авторизации» — программа откроет нужные страницы в браузере "
            "по умолчанию и поможет создать приложение и получить токен.\n"
            "2. Либо вручную: откройте oauth.yandex.ru, создайте приложение «Для доступа к API "
            "или отладки», добавьте доступы cloud_api:disk.read, cloud_api:disk.write, "
            "cloud_api:disk.info, скопируйте ClientID и откройте ссылку вида "
            "https://oauth.yandex.ru/authorize?response_type=token&client_id=ВАШ_CLIENTID — "
            "после нажатия «Разрешить» скопируйте токен со страницы.\n"
            "3. Вставьте токен в поле ниже и нажмите «Проверить и сохранить»."
        )
        ttk.Label(self.onboarding, text=ob_text, justify="left", wraplength=710).pack(anchor="w")
        ob_btns = ttk.Frame(self.onboarding)
        ob_btns.pack(fill="x", pady=(8, 0))
        ttk.Button(
            ob_btns, text="Мастер авторизации (через браузер)…", command=self._open_wizard
        ).pack(side="left")
        ttk.Button(
            ob_btns, text="Открыть oauth.yandex.ru", command=lambda: webbrowser.open(OAUTH_SITE_URL)
        ).pack(side="left", padx=6)
        ob_copy = ttk.Frame(self.onboarding)
        ob_copy.pack(fill="x", pady=(6, 0))
        ttk.Label(ob_copy, text="Скопировать доступ (клик):", style="Sub.TLabel").pack(side="left")
        for scope in REQUESTED_SCOPES:
            self._copy_button(ob_copy, scope, scope).pack(side="left", padx=(6, 0))

        # Токен
        self.token_frame = ttk.LabelFrame(container, text="Токен Яндекс Диска", padding=10)
        self.token_frame.pack(fill="x", pady=(8, 0))
        row = ttk.Frame(self.token_frame)
        row.pack(fill="x")
        self.token_entry = ttk.Entry(row, textvariable=self.token_var, show="*")
        self.token_entry.pack(side="left", fill="x", expand=True)
        ttk.Checkbutton(
            row, text="Показать", variable=self.show_token_var, command=self._toggle_token_visibility
        ).pack(side="left", padx=(6, 0))
        self.token_check_btn = ttk.Button(
            row, text="Проверить и сохранить", command=self._check_token_only
        )
        self.token_check_btn.pack(side="left", padx=(6, 0))
        row2 = ttk.Frame(self.token_frame)
        row2.pack(fill="x", pady=(8, 0))
        ttk.Button(
            row2, text="Мастер авторизации (через браузер)…", command=self._open_wizard
        ).pack(side="left")
        ttk.Label(
            row2, text="Токен хранится в config.json рядом с программой", style="Sub.TLabel"
        ).pack(side="left", padx=10)

        # Папки
        folders_frame = ttk.LabelFrame(container, text="Папки для синхронизации", padding=10)
        folders_frame.pack(fill="x", pady=(8, 0))
        list_row = ttk.Frame(folders_frame)
        list_row.pack(fill="x")
        self.folders_list = tk.Listbox(list_row, height=4, activestyle="dotbox", font=("Segoe UI", 9))
        self.folders_list.pack(side="left", fill="x", expand=True)
        sb = ttk.Scrollbar(list_row, orient="vertical", command=self.folders_list.yview)
        sb.pack(side="right", fill="y")
        self.folders_list.configure(yscrollcommand=sb.set)
        fbtns = ttk.Frame(folders_frame)
        fbtns.pack(fill="x", pady=(8, 0))
        ttk.Button(fbtns, text="Добавить папку…", command=self._add_folder).pack(side="left")
        ttk.Button(fbtns, text="Убрать выбранную", command=self._remove_folder).pack(
            side="left", padx=6
        )
        ttk.Label(
            fbtns, text="на Диске: disk:/FolderMirror/<имя папки>", style="Sub.TLabel"
        ).pack(side="left", padx=8)
        self._refresh_folders_list()

        # Настройки
        opts = ttk.LabelFrame(container, text="Настройки", padding=10)
        opts.pack(fill="x", pady=(10, 0))
        ttk.Checkbutton(
            opts,
            text="При запуске сразу начинать синхронизацию и сворачивать окно в трей",
            variable=self.minimize_var,
        ).pack(anchor="w")
        threads_row = ttk.Frame(opts)
        threads_row.pack(fill="x", pady=(6, 0))
        ttk.Label(threads_row, text="Максимум потоков:").pack(side="left")
        self.parallel_spin = tk.Spinbox(
            threads_row, from_=1, to=16, width=4, justify="center",
            textvariable=self.parallel_var,
        )
        self.parallel_spin.pack(side="left", padx=(6, 14))
        ttk.Checkbutton(
            threads_row,
            text="Адаптивно: быстро — до максимума, большой или медленный файл — 1 поток",
            variable=self.adaptive_var,
        ).pack(side="left")
        ttk.Label(
            opts,
            text="В адаптивном режиме мелкие файлы идут параллельно; файлы больше 50 МБ "
                 "и операции дольше 10 секунд выполняются по одному, получая всю скорость соединения.",
            style="Sub.TLabel", justify="left", wraplength=780,
        ).pack(anchor="w", pady=(4, 0))

        # Кнопки действий
        actions = ttk.Frame(container)
        actions.pack(fill="x", pady=(10, 0))
        self.start_btn = ttk.Button(
            actions, text="Сохранить и запустить синхронизацию", style="Accent.TButton",
            command=self._save_and_start,
        )
        self.start_btn.pack(side="left")
        self.stop_btn = ttk.Button(
            actions, text="Остановить синхронизацию", command=self._stop_sync
        )
        self.stop_btn.pack(side="left", padx=8)
        self.quit_btn = ttk.Button(actions, text="Выход", command=self._do_quit)
        self.quit_btn.pack(side="right")

        # Текущий статус: что происходит, потоки и причина простоя
        status_frame = ttk.LabelFrame(container, text="Текущий статус", padding=(10, 6))
        status_frame.pack(fill="x", pady=(10, 0))
        self.activity_label = ttk.Label(
            status_frame, text="", font=("Segoe UI", 10, "bold")
        )
        self.activity_label.pack(anchor="w")
        self.status_detail_label = ttk.Label(
            status_frame, text="", style="Sub.TLabel", justify="left", wraplength=790
        )
        self.status_detail_label.pack(anchor="w", pady=(2, 0))

        # Журнал
        log_frame = ttk.LabelFrame(container, text="Журнал", padding=8)
        log_frame.pack(fill="both", expand=True, pady=(10, 0))
        log_row = ttk.Frame(log_frame)
        log_row.pack(fill="both", expand=True)
        self.log_text = tk.Text(
            log_row, height=6, state="disabled", wrap="word", font=("Consolas", 9),
            background="#fbfbfb", relief="flat",
        )
        self.log_text.pack(side="left", fill="both", expand=True)
        lsb = ttk.Scrollbar(log_row, orient="vertical", command=self.log_text.yview)
        lsb.pack(side="right", fill="y")
        self.log_text.configure(yscrollcommand=lsb.set)

    def _toggle_token_visibility(self) -> None:
        self.token_entry.configure(show="" if self.show_token_var.get() else "*")

    def _refresh_folders_list(self) -> None:
        self.folders_list.delete(0, "end")
        root = (self.cfg.remote_root_clean() if self.cfg else Config().remote_root_clean())
        for m in self.folders:
            sub = m.remote.strip("/") or Path(m.local).name
            self.folders_list.insert("end", f"{m.local}   →   {root}/{sub}")

    def _update_onboarding_visibility(self) -> None:
        if self.token_var.get().strip():
            self.onboarding.pack_forget()
        elif not self.onboarding.winfo_ismapped():
            self.onboarding.pack(fill="x", pady=(0, 8), before=self.token_frame)

    # ---------- вспомогательные ----------
    def _call_ui(self, fn: Callable[[], None]) -> None:
        self.ui_queue.put(("call", fn))

    # ---------- буфер обмена ----------
    def _copy_with_feedback(self, button: ttk.Button, value: str,
                            done_text: str = "✓ Скопировано") -> None:
        try:
            self.root.clipboard_clear()
            self.root.clipboard_append(value)
            self.root.update_idletasks()
        except Exception as exc:  # noqa: BLE001
            messagebox.showerror("FolderMirror", f"Не удалось скопировать в буфер обмена:\n{exc}")
            return
        original = str(button.cget("text"))
        try:
            button.configure(text=done_text)
        except Exception:  # noqa: BLE001
            pass

        def restore() -> None:
            try:
                if button.winfo_exists():
                    button.configure(text=original)
            except Exception:  # noqa: BLE001
                pass

        try:
            self.root.after(1400, restore)
        except Exception:  # noqa: BLE001
            pass
        self.logger.info("Скопировано в буфер обмена: %s", value)

    def _copy_button(self, parent: tk.Misc, value: str, label: str | None = None,
                     done_text: str = "✓ Скопировано") -> ttk.Button:
        btn = ttk.Button(parent, text=label if label is not None else f"Копировать: {value}")
        btn.configure(
            command=lambda b=btn, v=value, d=done_text: self._copy_with_feedback(b, v, d)
        )
        return btn

    def _poll_queue(self) -> None:
        if self._closing:
            return
        try:
            for _ in range(300):
                kind, payload = self.ui_queue.get_nowait()
                if kind == "log":
                    self._append_log(payload)
                elif kind == "call":
                    try:
                        payload()
                    except Exception:  # noqa: BLE001
                        self.logger.exception("Ошибка обработки события интерфейса")
        except queue.Empty:
            pass
        if self._closing:
            return
        self._update_status_ui()
        self.root.after(150, self._poll_queue)

    def _append_log(self, line: str) -> None:
        self.log_text.configure(state="normal")
        self.log_text.insert("end", line + "\n")
        self._log_line_count += 1
        if self._log_line_count > 800:
            self.log_text.delete("1.0", "200.0")
            self._log_line_count -= 200
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def _is_configured(self) -> bool:
        return bool(self.token_var.get().strip() and self.folders)

    def _update_status_ui(self, force: bool = False) -> None:
        running = self.controller.running
        snap = self.controller.status_snapshot()
        if snap is not None:
            self._last_snapshot = snap
        elif not running:
            snap = self._last_snapshot
        view = build_status_view(
            running, snap, stopping=self._stopping,
            stopped_by_user=self._stopped_by_user,
        )
        key = (
            running, self._stopping, self._stopped_by_user,
            view.header, view.color, view.activity, view.detail,
        )
        if not force and key == self._last_status_key:
            return
        self._last_status_key = key
        self._last_running_ui = running
        self.status_label.configure(text=view.header, foreground=view.color)
        self.activity_label.configure(text=view.activity)
        self.status_detail_label.configure(text=view.detail)
        self.stop_btn.configure(
            state="normal" if running and not self._stopping else "disabled"
        )
        if self.tray_icon is not None:
            try:
                if running:
                    short = view.activity
                    if len(short) > 70:
                        short = short[:67] + "…"
                    self.tray_icon.title = f"FolderMirror — {short}"
                else:
                    self.tray_icon.title = (
                        "FolderMirror — синхронизация не запущена"
                    )
            except Exception:  # noqa: BLE001
                pass

    def _set_busy(self, busy: bool, button_text: str | None = None) -> None:
        self._busy = busy
        if busy:
            self.start_btn.configure(state="disabled", text=button_text or "Подождите…")
        else:
            self.start_btn.configure(state="normal", text="Сохранить и запустить синхронизацию")

    # ---------- трей ----------
    def _setup_tray(self) -> None:
        try:
            import pystray
        except Exception as exc:  # noqa: BLE001
            self.logger.warning("Системный трей недоступен: %s", exc)
            return
        try:
            image = make_tray_image(64)
            try:
                from PIL import ImageTk

                self._icon_photo = ImageTk.PhotoImage(image)
                self.root.iconphoto(True, self._icon_photo)
            except Exception:  # noqa: BLE001
                pass
            menu = pystray.Menu(
                pystray.MenuItem("Открыть FolderMirror", self._tray_open, default=True),
                pystray.MenuItem("Синхронизировать сейчас", self._tray_sync_now),
                pystray.MenuItem("Остановить синхронизацию", self._tray_stop),
                pystray.Menu.SEPARATOR,
                pystray.MenuItem("Выход", self._tray_quit),
            )
            self.tray_icon = pystray.Icon("FolderMirror", image, "FolderMirror", menu)
            self.tray_thread = threading.Thread(target=self._run_tray, daemon=True)
            self.tray_thread.start()
        except Exception as exc:  # noqa: BLE001
            self.tray_icon = None
            self.logger.warning("Не удалось создать иконку в трее: %s", exc)

    def _run_tray(self) -> None:
        try:
            self.tray_icon.run()
        except Exception as exc:  # noqa: BLE001
            self.logger.error("Ошибка работы иконки в трее: %s", exc)

    def _tray_open(self, icon: Any, item: Any) -> None:
        self._call_ui(self._show_window)

    def _tray_sync_now(self, icon: Any, item: Any) -> None:
        self._call_ui(self._sync_now_action)

    def _tray_stop(self, icon: Any, item: Any) -> None:
        self._call_ui(self._stop_sync)

    def _tray_quit(self, icon: Any, item: Any) -> None:
        self._call_ui(self._do_quit)

    def _notify(self, message: str, title: str = "FolderMirror") -> None:
        if self.tray_icon is None:
            return
        try:
            self.tray_icon.notify(message, title)
        except Exception:  # noqa: BLE001
            pass

    def _show_window(self) -> None:
        self.root.deiconify()
        self.root.state("normal")
        self.root.lift()
        try:
            self.root.attributes("-topmost", True)
            self.root.after(250, lambda: self.root.attributes("-topmost", False))
        except Exception:  # noqa: BLE001
            pass
        self.root.focus_force()

    # ---------- действия с папками ----------
    def _add_folder(self) -> None:
        path = filedialog.askdirectory(title="Выберите папку для синхронизации")
        if not path:
            return
        local = os.path.abspath(path)
        if any(os.path.normcase(os.path.abspath(m.local)) == os.path.normcase(local)
               for m in self.folders):
            messagebox.showinfo("FolderMirror", "Эта папка уже добавлена.")
            return
        remote = Path(local).name
        self.folders.append(FolderMapping(local=local, remote=remote))
        self._refresh_folders_list()
        self.logger.info("Добавлена папка: %s", local)

    def _remove_folder(self) -> None:
        sel = self.folders_list.curselection()
        if not sel:
            messagebox.showinfo("FolderMirror", "Выберите папку в списке.")
            return
        idx = sel[0]
        removed = self.folders.pop(idx)
        self._refresh_folders_list()
        self.logger.info("Убрана папка: %s", removed.local)

    # ---------- работа с токеном ----------
    def _open_wizard(self) -> None:
        win = tk.Toplevel(self.root)
        win.title("Мастер авторизации — FolderMirror")
        win.geometry("740x680")
        win.minsize(700, 620)
        win.transient(self.root)
        win.grab_set()
        frame = ttk.Frame(win, padding=14)
        frame.pack(fill="both", expand=True)

        ttk.Label(
            frame, text="Вариант 1 — автоматически (рекомендуется)", font=("Segoe UI", 11, "bold")
        ).pack(anchor="w")
        text1 = (
            "1. Нажмите «Открыть страницу создания приложения» (откроется браузер по умолчанию).\n"
            "2. Тип приложения: «Для авторизации пользователей», платформа «Веб-сервисы».\n"
            "3. В поле Redirect URI вставьте значение ниже (кнопка «Копировать»).\n"
            "4. В «Доступ к данным» выберите доступы, нажимая на кнопки-доступы ниже — "
            "каждый скопируется в буфер обмена.\n"
            "5. Создайте приложение и скопируйте ClientID.\n"
            "6. Вставьте ClientID ниже и нажмите «Получить токен» — откроется браузер, "
            "нажмите «Разрешить». Токен сохранится автоматически."
        )
        ttk.Label(frame, text=text1, justify="left", wraplength=700).pack(anchor="w", pady=(4, 6))

        redir_row = ttk.Frame(frame)
        redir_row.pack(fill="x", pady=(0, 4))
        ttk.Label(redir_row, text="Redirect URI:").pack(side="left")
        ttk.Label(redir_row, text=callback_redirect_uri(), font=("Consolas", 10)).pack(
            side="left", padx=8
        )
        self._copy_button(redir_row, callback_redirect_uri(), "Копировать").pack(side="left")

        scope_row = ttk.Frame(frame)
        scope_row.pack(fill="x", pady=(0, 4))
        ttk.Label(scope_row, text="Доступы (клик — копирует):").pack(side="left")
        for scope in REQUESTED_SCOPES:
            self._copy_button(scope_row, scope, scope).pack(side="left", padx=(6, 0))
        ttk.Label(
            frame, text="Например, нажмите cloud_api:disk.read → в буфере окажется это значение.",
            style="Sub.TLabel",
        ).pack(anchor="w")

        row = ttk.Frame(frame)
        row.pack(fill="x", pady=(8, 6))
        ttk.Button(
            row, text="1. Открыть страницу создания приложения",
            command=lambda: webbrowser.open(APP_NEW_AUTH_URL),
        ).pack(side="left")
        ttk.Button(
            row, text="2. Открыть oauth.yandex.ru",
            command=lambda: webbrowser.open(OAUTH_SITE_URL),
        ).pack(side="left", padx=6)

        cid_row = ttk.Frame(frame)
        cid_row.pack(fill="x", pady=(0, 4))
        ttk.Label(cid_row, text="ClientID:").pack(side="left")
        cid_var = tk.StringVar()
        cid_entry = ttk.Entry(cid_row, textvariable=cid_var)
        cid_entry.pack(side="left", fill="x", expand=True, padx=6)
        get_btn = ttk.Button(
            cid_row, text="Получить токен",
            command=lambda: self._wizard_get_token(win, cid_var, status_var, get_btn),
        )
        get_btn.pack(side="left")

        status_var = tk.StringVar(value="")
        status_lbl = ttk.Label(frame, textvariable=status_var, foreground="#555555",
                               wraplength=700, justify="left")
        status_lbl.pack(anchor="w", pady=(2, 6))

        ttk.Separator(frame, orient="horizontal").pack(fill="x", pady=6)

        ttk.Label(
            frame, text="Вариант 2 — вручную (приложение «Для доступа к API»)",
            font=("Segoe UI", 11, "bold"),
        ).pack(anchor="w")
        text2 = (
            "1. Создайте приложение «Для доступа к API или отладки» и добавьте доступы "
            "(кнопки выше копируют их в буфер обмена).\n"
            "2. Вставьте ClientID ниже — ссылка для подтверждения сформируется сама. "
            "Скопируйте её кнопкой или откройте в браузере.\n"
            "3. После нажатия «Разрешить» скопируйте токен со страницы и вставьте его "
            "в главном окне в поле «Токен Яндекс Диска»."
        )
        ttk.Label(frame, text=text2, justify="left", wraplength=700).pack(anchor="w", pady=(4, 6))

        row2 = ttk.Frame(frame)
        row2.pack(fill="x", pady=(0, 4))
        ttk.Label(row2, text="ClientID:").pack(side="left")
        manual_cid_var = tk.StringVar()
        ttk.Entry(row2, textvariable=manual_cid_var).pack(side="left", fill="x", expand=True, padx=6)
        manual_link_var = tk.StringVar(value="")
        link_row = ttk.Frame(frame)
        link_row.pack(fill="x", pady=(0, 4))
        ttk.Label(link_row, text="Ссылка:").pack(side="left")
        link_entry = ttk.Entry(link_row, textvariable=manual_link_var, state="readonly")
        link_entry.pack(side="left", fill="x", expand=True, padx=6)
        link_copy_btn = ttk.Button(link_row, text="Копировать ссылку")
        link_copy_btn.pack(side="left")
        ttk.Button(
            link_row, text="Открыть",
            command=lambda: self._open_manual_auth(manual_cid_var.get()),
        ).pack(side="left", padx=(6, 0))

        def update_manual_link(*_args: Any) -> None:
            cid = manual_cid_var.get().strip()
            manual_link_var.set(build_implicit_url(cid) if cid else "")

        manual_cid_var.trace_add("write", update_manual_link)

        def copy_manual_link() -> None:
            link = manual_link_var.get().strip()
            if not link:
                messagebox.showwarning("FolderMirror", "Сначала введите ClientID.", parent=win)
                return
            self._copy_with_feedback(link_copy_btn, link, "✓ Ссылка скопирована")

        link_copy_btn.configure(command=copy_manual_link)
        link_entry.bind("<Button-1>", lambda _e: link_entry.focus_set())

        bottom = ttk.Frame(frame)
        bottom.pack(fill="x", pady=(8, 0))
        ttk.Button(
            bottom, text="Открыть oauth.yandex.ru",
            command=lambda: webbrowser.open(OAUTH_SITE_URL),
        ).pack(side="left")
        ttk.Button(bottom, text="Закрыть", command=win.destroy).pack(side="right")
        cid_entry.focus_set()

    def _open_manual_auth(self, client_id: str) -> None:
        client_id = client_id.strip()
        if not client_id:
            messagebox.showwarning("FolderMirror", "Сначала введите ClientID.")
            return
        webbrowser.open(build_implicit_url(client_id))

    def _wizard_get_token(self, win: tk.Toplevel, cid_var: tk.StringVar,
                          status_var: tk.StringVar, button: ttk.Button) -> None:
        if self._wizard_busy:
            return
        client_id = cid_var.get().strip()
        if not client_id:
            messagebox.showwarning("FolderMirror", "Введите ClientID приложения.", parent=win)
            return
        self._wizard_busy = True
        button.configure(state="disabled")
        status_var.set("Открываю браузер и жду подтверждения доступа…")

        def status_print(msg: str) -> None:
            if msg.startswith("http"):
                return  # длинную ссылку не показываем в статусе — браузер уже открыт
            if msg.startswith("Открываю"):
                msg = "Открываю браузер и жду подтверждения доступа…"
            self._call_ui(lambda: status_var.set(msg))

        def worker() -> None:
            try:
                data = authorize_via_localhost(
                    client_id,
                    open_browser=webbrowser.open,
                    print_fn=status_print,
                )
                token = str(data.get("access_token", ""))
                if not token:
                    raise OAuthError("В ответе OAuth нет access_token")
                info = YandexDiskClient(token).get_disk_info()
            except Exception as exc:  # noqa: BLE001
                self._call_ui(lambda: self._wizard_failed(win, status_var, button, exc))
                return
            self._call_ui(lambda: self._wizard_success(win, status_var, button, token, info))

        threading.Thread(target=worker, name="FolderMirrorOAuth", daemon=True).start()

    def _wizard_failed(self, win: tk.Toplevel, status_var: tk.StringVar,
                       button: ttk.Button, exc: Exception) -> None:
        self._wizard_busy = False
        if not win.winfo_exists():
            return
        button.configure(state="normal")
        msg = f"Не удалось получить токен: {exc}"
        status_var.set(msg)
        self.logger.warning(msg)
        messagebox.showerror(
            "FolderMirror",
            msg + "\n\nПроверьте: тип приложения «Для авторизации пользователей», "
            f"Redirect URI {callback_redirect_uri()}, доступы cloud_api:disk.*. "
            "Либо используйте вариант 2 (вручную).",
            parent=win,
        )

    def _wizard_success(self, win: tk.Toplevel, status_var: tk.StringVar,
                        button: ttk.Button, token: str, info: dict) -> None:
        self._wizard_busy = False
        self.token_var.set(token)
        self.show_token_var.set(False)
        self._toggle_token_visibility()
        self._persist_current()
        self._update_onboarding_visibility()
        login = (info.get("user") or {}).get("login", "?")
        self.logger.info("Токен получен через мастер авторизации (аккаунт %s)", login)
        if win.winfo_exists():
            button.configure(state="normal")
            status_var.set(f"Готово! Аккаунт: {login}")
            messagebox.showinfo(
                "FolderMirror",
                f"Токен получен и сохранён. Аккаунт: {login}.\n"
                "Теперь добавьте папку для синхронизации и нажмите "
                "«Сохранить и запустить синхронизацию».",
                parent=win,
            )
            win.destroy()

    # ---------- сохранение / проверка ----------
    def _collect_cfg(self) -> Config:
        base = self.cfg if self.cfg is not None else Config()
        base.token = self.token_var.get().strip()
        base.folders = list(self.folders)
        base.minimize_on_start = bool(self.minimize_var.get())
        try:
            workers = int(str(self.parallel_var.get()).strip())
        except (TypeError, ValueError):
            workers = Config().parallel_workers
        workers = max(1, min(16, workers))
        self.parallel_var.set(str(workers))
        base.parallel_workers = workers
        base.adaptive_threads = bool(self.adaptive_var.get())
        return base

    def _persist_current(self) -> None:
        cfg = self._collect_cfg()
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        save_config(cfg, self.config_path)
        self.cfg = cfg
        self._refresh_folders_list()

    def _check_token_only(self) -> None:
        if self._busy:
            return
        token = self.token_var.get().strip()
        if not token:
            messagebox.showwarning("FolderMirror", "Вставьте токен в поле.")
            self._update_onboarding_visibility()
            return
        self._set_busy(True, "Проверяю токен…")

        def worker() -> None:
            try:
                info = YandexDiskClient(token).get_disk_info()
            except Exception as exc:  # noqa: BLE001
                self._call_ui(lambda: self._on_token_checked(token, None, exc))
                return
            self._call_ui(lambda: self._on_token_checked(token, info, None))

        threading.Thread(target=worker, daemon=True).start()

    def _on_token_checked(self, token: str, info: dict | None, exc: Exception | None) -> None:
        self._set_busy(False)
        if exc is not None or info is None:
            self.logger.warning("Проверка токена не удалась: %s", exc)
            messagebox.showerror("FolderMirror", f"Токен не подошёл:\n{exc}")
            return
        self._persist_current()
        self._update_onboarding_visibility()
        login = (info.get("user") or {}).get("login", "?")
        total = float(info.get("total_space") or 0) / 1024 ** 3
        used = float(info.get("used_space") or 0) / 1024 ** 3
        self.logger.info("Токен действителен: аккаунт %s, занято %.2f из %.2f ГБ",
                         login, used, total)
        messagebox.showinfo(
            "FolderMirror",
            f"Токен действителен и сохранён.\nАккаунт: {login}\n"
            f"Занято {used:.2f} ГБ из {total:.2f} ГБ.",
        )

    # ---------- запуск / остановка ----------
    def _save_and_start(self) -> None:
        if self._busy:
            return
        token = self.token_var.get().strip()
        if not token:
            self._update_onboarding_visibility()
            messagebox.showwarning(
                "FolderMirror",
                "Сначала получите и вставьте OAuth-токен Яндекс Диска (см. инструкцию в окне).",
            )
            return
        if not self.folders:
            messagebox.showwarning(
                "FolderMirror", "Добавьте хотя бы одну папку для синхронизации."
            )
            return
        self._set_busy(True, "Проверяю токен…")
        folders = list(self.folders)

        def worker() -> None:
            try:
                info = YandexDiskClient(token).get_disk_info()
            except Exception as exc:  # noqa: BLE001
                self._call_ui(lambda: self._on_start_validation_failed(exc))
                return
            self._call_ui(lambda: self._on_start_validated(token, folders, info))

        threading.Thread(target=worker, daemon=True).start()

    def _on_start_validation_failed(self, exc: Exception) -> None:
        self._set_busy(False)
        self.logger.warning("Не удалось запустить синхронизацию: %s", exc)
        messagebox.showerror(
            "FolderMirror", f"Токен не прошёл проверку:\n{exc}\n\nПроверьте токен и доступы."
        )

    def _on_start_validated(self, token: str, folders: list[FolderMapping], info: dict) -> None:
        self._set_busy(False)
        self.token_var.set(token)
        self.folders = folders
        self._persist_current()
        self._update_onboarding_visibility()
        login = (info.get("user") or {}).get("login", "?")
        self.logger.info("Токен проверен, аккаунт: %s", login)
        self._start_sync(minimize=bool(self.minimize_var.get()))

    def _start_sync(self, minimize: bool = False, startup: bool = False) -> None:
        cfg = self._collect_cfg() if not startup else (self.cfg or self._collect_cfg())
        try:
            self.controller.start(cfg)
        except Exception as exc:  # noqa: BLE001
            self.logger.error("Не удалось запустить синхронизацию: %s", exc)
            if startup:
                self._show_window()
            else:
                messagebox.showerror("FolderMirror", f"Не удалось запустить синхронизацию:\n{exc}")
            self._update_status_ui(force=True)
            return
        self._stopping = False
        self._stopped_by_user = False
        self._last_snapshot = None
        self._update_status_ui(force=True)
        if minimize:
            self.root.withdraw()
            self.root.after(
                700, lambda: self._notify(
                    "FolderMirror запущен и свёрнут в трей. Синхронизация работает."
                )
            )

    def _stop_sync(self) -> None:
        if not self.controller.running:
            self._stopping = False
            self._update_status_ui(force=True)
            return
        if self._stopping:
            return
        self._stopping = True
        self._stopped_by_user = True
        self.logger.info("Останавливаю синхронизацию…")
        self.stop_btn.configure(state="disabled")
        self.status_label.configure(
            text="… Останавливаю синхронизацию", foreground="#b45309"
        )
        # Сигнал отмены уходит в клиент API сразу: незавершённые HTTP-повторы
        # и текущая сверка прерываются, а ожидание потока идёт в фоне.
        self.controller.request_stop()
        threading.Thread(
            target=self._stop_worker, name="FolderMirrorStop", daemon=True
        ).start()

    def _stop_worker(self) -> None:
        try:
            while self.controller.running:
                self.controller.stop(join_timeout=1.0)
        except Exception:  # noqa: BLE001
            logger.exception("Ошибка остановки синхронизации")
        self._call_ui(self._on_stop_finished)

    def _on_stop_finished(self) -> None:
        self._stopping = False
        if self.controller.running:
            logger.warning("Синхронизация ещё завершает операцию, продолжаю ожидание…")
            self._stop_sync()
            return
        self.logger.info("Синхронизация остановлена")
        self._update_status_ui(force=True)

    def _sync_now_action(self) -> None:
        if self.controller.sync_now():
            self.logger.info("Запрошена внеочередная синхронизация")
            return
        if self._is_configured():
            self._start_sync(minimize=False)
        else:
            self._show_window()
            messagebox.showinfo(
                "FolderMirror",
                "Синхронизация не настроена: получите токен и добавьте папку.",
            )

    # ---------- закрытие ----------
    def _on_close(self) -> None:
        if self.tray_icon is not None:
            self.root.withdraw()
            if not self._tray_hide_notified:
                self._tray_hide_notified = True
                self._notify(
                    "FolderMirror свёрнут в трей и продолжает работать. "
                    "Щёлкните по значку, чтобы открыть окно."
                )
        else:
            self._do_quit()

    def _do_quit(self) -> None:
        if self._closing:
            return
        self._closing = True
        try:
            self.controller.request_stop()
            self.controller.stop(join_timeout=3.0)
        except Exception:  # noqa: BLE001
            pass
        if self.tray_icon is not None:
            try:
                self.tray_icon.stop()
            except Exception:  # noqa: BLE001
                pass
        try:
            self.root.quit()
            self.root.destroy()
        except Exception:  # noqa: BLE001
            pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="FolderMirror", add_help=False)
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--smoke-test", type=float, default=0.0)
    args, _unknown = parser.parse_known_args(argv)

    try:
        ctypes.windll.shcore.SetProcessDpiAwareness(1)
    except Exception:  # noqa: BLE001
        pass

    root = tk.Tk()
    app = FolderMirrorApp(root, Path(args.config))
    if args.smoke_test > 0:
        root.after(int(args.smoke_test * 1000), app._do_quit)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
