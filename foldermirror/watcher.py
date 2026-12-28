"""Отслеживание изменений файлов и цикл синхронизации."""

from __future__ import annotations

import logging
import os
import threading
import time
from pathlib import Path

from .api import SyncCancelled
from .config import Config
from .sync import SyncEngine

log = logging.getLogger(__name__)

try:
    from watchdog.events import FileSystemEvent, FileSystemEventHandler
    from watchdog.observers import Observer

    WATCHDOG_AVAILABLE = True
except ImportError:  # pragma: no cover - зависит от окружения
    FileSystemEvent = object  # type: ignore[assignment,misc]
    FileSystemEventHandler = object  # type: ignore[assignment,misc]
    Observer = None  # type: ignore[assignment]
    WATCHDOG_AVAILABLE = False


LOCAL_EVENT_TYPES = {"created", "modified", "deleted", "moved", "closed"}


class _Handler(FileSystemEventHandler):
    def __init__(self, service: "FolderMirrorService", index: int, root: Path):
        super().__init__()
        self.service = service
        self.index = index
        self.root = root

    def on_any_event(self, event: FileSystemEvent) -> None:
        if getattr(event, "event_type", None) not in LOCAL_EVENT_TYPES:
            return
        src = getattr(event, "src_path", "")
        try:
            rel = os.path.relpath(src, self.root).replace("\\", "/")
        except ValueError:
            rel = str(src)
        if rel.startswith(".."):
            return
        is_dir = bool(getattr(event, "is_directory", False))
        if self.service.cfg.is_excluded(rel, is_dir):
            return
        self.service.notify_local_change(self.index)


class FolderMirrorService:
    def __init__(self, cfg: Config, engine: SyncEngine):
        self.cfg = cfg
        self.engine = engine
        self.status = engine.status
        self.status.configure(engine.parallel_workers, engine.adaptive_threads)
        self.stop_event = threading.Event()
        # Клиент проверяет этот же event и прерывает HTTP-повторы/загрузки,
        # а также пишет в общий статус причину паузы перед повтором.
        try:
            engine.client.cancel_event = self.stop_event
            engine.client.status = self.status
        except Exception:  # noqa: BLE001
            pass
        self._lock = threading.Lock()
        self._stop_lock = threading.Lock()
        self._dirty: set[int] = set()
        self._last_event: dict[int, float] = {}
        self._last_poll: dict[int, float] = {}
        self._observers: list[object] = []
        self._watchdog_active = False
        self._last_error = ""

    # ---------- уведомления от watchdog ----------
    def notify_local_change(self, index: int) -> None:
        with self._lock:
            self._dirty.add(index)
            self._last_event[index] = time.monotonic()

    def request_reconcile_all(self) -> None:
        """Запросить внеочередную сверку всех папок (например, из меню трея)."""
        with self._lock:
            for idx in range(len(self.cfg.folders)):
                self._dirty.add(idx)
                self._last_event[idx] = 0.0

    # ---------- запуск наблюдателей ----------
    def start_watchers(self) -> None:
        self._watchdog_active = False
        if not WATCHDOG_AVAILABLE or Observer is None:
            log.warning(
                "watchdog не установлен — изменения будут обнаруживаться "
                "только опросом раз в %.0f c (pip install watchdog)",
                self.cfg.poll_interval,
            )
            return
        for idx, m in enumerate(self.cfg.folders):
            if self.stop_event.is_set():
                break
            root = Path(os.path.abspath(os.path.expanduser(m.local)))
            if not root.exists():
                log.error("Папка для наблюдения не существует: %s", root)
                continue
            handler = _Handler(self, idx, root)
            observer = Observer(timeout=1.0)
            observer.schedule(handler, str(root), recursive=True)
            observer.daemon = True
            observer.start()
            self._observers.append(observer)
            log.info("Наблюдение включено: %s", root)
        self._watchdog_active = bool(self._observers)

    def request_stop(self) -> None:
        """Быстрый сигнал остановки без ожидания потоков (можно звать из UI)."""
        if not self.stop_event.is_set():
            self.status.update(
                phase="stopping", activity="Остановка синхронизации",
                reason="остановка по запросу пользователя",
            )
        self.stop_event.set()

    def stop(self) -> None:
        self.stop_event.set()
        with self._stop_lock:
            observers, self._observers = self._observers, []
        for observer in observers:
            try:
                observer.stop()  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
        for observer in observers:
            try:
                observer.join(timeout=2)  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass

    # ---------- синхронизация ----------
    def _safe_reconcile(self, idx: int, reason: str) -> bool:
        """Возвращает False, если проход прерван остановкой службы."""
        if self.stop_event.is_set():
            return False
        m = self.cfg.folders[idx]
        log.debug("Синхронизация [%s]: %s -> %s", reason, m.local, self.cfg.remote_for(m))
        try:
            counts = self.engine.reconcile(m)
            if counts.get("errors"):
                self._last_error = (
                    f"ошибки при синхронизации: {counts['errors']} (подробности в журнале)"
                )
            else:
                self._last_error = ""
            return not self.stop_event.is_set()
        except SyncCancelled:
            log.info("Синхронизация прервана остановкой")
            self.status.update(
                phase="stopped", activity="Синхронизация остановлена",
                reason="остановлена пользователем", active_threads=0,
                target_threads=0, active_uploads=0, active_downloads=0,
                active_deletes=0,
            )
            return False
        except Exception as exc:  # noqa: BLE001
            log.error("Ошибка синхронизации папки %s: %s", m.local, exc)
            self._last_error = str(exc)
            self.status.update(
                phase="error", activity="Ошибка синхронизации",
                reason=f"{m.local}: {exc}", folder=m.local,
                active_threads=0, target_threads=0, active_uploads=0,
                active_downloads=0, active_deletes=0,
            )
            return not self.stop_event.is_set()

    def sync_once(self) -> None:
        for idx in range(len(self.cfg.folders)):
            if not self._safe_reconcile(idx, "once"):
                break

    def _idle_status(self, now: float) -> None:
        """Обновить статус ожидания: пауза затишья или обратный отсчёт до опроса."""
        with self._lock:
            dirty = sorted(self._dirty)
            last_events = dict(self._last_event)
            last_polls = dict(self._last_poll)
        if dirty:
            remaining = max(
                0.0,
                min(self.cfg.stable_wait - (now - last_events.get(i, 0.0)) for i in dirty),
            )
            idx = min(dirty, key=lambda i: last_events.get(i, 0.0))
            folder = self.cfg.folders[idx].local if idx < len(self.cfg.folders) else ""
            self.status.update(
                phase="debounce", activity="Обнаружены изменения — пауза затишья",
                reason=f"синхронизация начнётся через {remaining:.1f} с",
                folder=folder, active_threads=0, target_threads=0,
                active_uploads=0, active_downloads=0, active_deletes=0,
            )
            return

        waits: list[float] = []
        for idx in range(len(self.cfg.folders)):
            if idx not in last_polls:
                waits.append(0.0)
            else:
                waits.append(max(0.0, self.cfg.poll_interval - (now - last_polls[idx])))
        next_due = max(0.0, min(waits)) if waits else max(0.0, self.cfg.poll_interval)
        watch = (
            "наблюдение watchdog включено"
            if self._watchdog_active
            else "watchdog недоступен — только опрос"
        )
        if self._last_error:
            activity = "Ожидание изменений (прошлая сверка с ошибкой)"
            reason = (
                f"причина: {self._last_error}; следующий опрос через "
                f"{next_due:.0f} с; {watch}"
            )
        else:
            activity = "Ожидание изменений"
            reason = f"следующий плановый опрос через {next_due:.0f} с; {watch}"
        self.status.update(
            phase="waiting", activity=activity, reason=reason, folder="",
            active_threads=0, target_threads=0, active_uploads=0,
            active_downloads=0, active_deletes=0,
        )

    def run_forever(self) -> None:
        try:
            self.status.update(
                phase="starting", activity="Запуск синхронизации",
                reason="подключение к Яндекс Диску и первичная проверка папок",
                folder="", active_threads=0, target_threads=0,
                active_uploads=0, active_downloads=0, active_deletes=0,
                files_done=0, files_total=0,
            )
            self.start_watchers()
            for idx in range(len(self.cfg.folders)):
                if self.stop_event.is_set():
                    return
                if not self._safe_reconcile(idx, "startup"):
                    return
                self._last_poll[idx] = time.monotonic()
            if self.stop_event.is_set():
                return

            workers = self.engine.parallel_workers
            if workers <= 1:
                threads = "1"
            elif self.engine.adaptive_threads:
                threads = f"до {workers}, адаптивно"
            else:
                threads = str(workers)
            log.info(
                "Синхронизация запущена (папок: %d, опрос раз в %.0f c, потоков: %s). "
                "Ctrl+C — выход.",
                len(self.cfg.folders), self.cfg.poll_interval, threads,
            )
            while not self.stop_event.is_set():
                now = time.monotonic()

                # 1) изменения, обнаруженные наблюдателем (после паузы затишья)
                with self._lock:
                    ready = [
                        idx for idx in self._dirty
                        if now - self._last_event.get(idx, 0.0) >= self.cfg.stable_wait
                    ]
                    for idx in ready:
                        self._dirty.discard(idx)
                if not ready:
                    self._idle_status(now)
                for idx in ready:
                    if not self._safe_reconcile(idx, "events"):
                        return
                    self._last_poll[idx] = time.monotonic()

                # 2) периодический опрос (удалённые изменения + страховка для локальных)
                now = time.monotonic()
                for idx in range(len(self.cfg.folders)):
                    if self.stop_event.is_set():
                        return
                    if now - self._last_poll.get(idx, 0.0) >= self.cfg.poll_interval:
                        if not self._safe_reconcile(idx, "poll"):
                            return
                        self._last_poll[idx] = time.monotonic()

                self.stop_event.wait(0.2)
        finally:
            self.stop()
            self.status.update(
                phase="stopped", activity="Синхронизация остановлена",
                reason="остановлена пользователем", folder="",
                active_threads=0, target_threads=0, active_uploads=0,
                active_downloads=0, active_deletes=0,
            )
