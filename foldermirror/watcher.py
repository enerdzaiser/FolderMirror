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
        self.stop_event = threading.Event()
        # Клиент проверяет этот же event и прерывает HTTP-повторы/загрузки.
        try:
            engine.client.cancel_event = self.stop_event
        except Exception:  # noqa: BLE001
            pass
        self._lock = threading.Lock()
        self._stop_lock = threading.Lock()
        self._dirty: set[int] = set()
        self._last_event: dict[int, float] = {}
        self._last_poll: dict[int, float] = {}
        self._observers: list[object] = []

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

    def request_stop(self) -> None:
        """Быстрый сигнал остановки без ожидания потоков (можно звать из UI)."""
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
            self.engine.reconcile(m)
            return not self.stop_event.is_set()
        except SyncCancelled:
            log.info("Синхронизация прервана остановкой")
            return False
        except Exception as exc:  # noqa: BLE001
            log.error("Ошибка синхронизации папки %s: %s", m.local, exc)
            return not self.stop_event.is_set()

    def sync_once(self) -> None:
        for idx in range(len(self.cfg.folders)):
            if not self._safe_reconcile(idx, "once"):
                break

    def run_forever(self) -> None:
        try:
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
