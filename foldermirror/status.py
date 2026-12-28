"""Потокобезопасный статус текущей синхронизации для GUI, трея и логов."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class StatusSnapshot:
    """Снимок состояния синхронизации (без блокировок)."""

    phase: str = "stopped"  # starting|scanning_local|scanning_remote|syncing|waiting|debounce|stopping|stopped|error|reconcile_done
    activity: str = ""
    reason: str = ""
    folder: str = ""
    active_threads: int = 0
    target_threads: int = 0
    max_threads: int = 1
    adaptive: bool = True
    active_uploads: int = 0
    active_downloads: int = 0
    active_deletes: int = 0
    files_done: int = 0
    files_total: int = 0
    checked_meta: int = 0
    checked_md5: int = 0
    md5_mismatches: int = 0
    updated_at: float = 0.0


class SyncStatus:
    """Изменяемое состояние, которое обновляют движок и служба синхронизации."""

    _FIELDS = (
        "phase",
        "activity",
        "reason",
        "folder",
        "active_threads",
        "target_threads",
        "max_threads",
        "adaptive",
        "active_uploads",
        "active_downloads",
        "active_deletes",
        "files_done",
        "files_total",
        "checked_meta",
        "checked_md5",
        "md5_mismatches",
        "updated_at",
    )

    def __init__(self, max_threads: int = 1, adaptive: bool = True):
        self._lock = threading.RLock()
        self._data = {name: getattr(StatusSnapshot(), name) for name in self._FIELDS}
        self.configure(max_threads, adaptive)

    def configure(self, max_threads: int, adaptive: bool) -> None:
        with self._lock:
            self._data["max_threads"] = max(1, int(max_threads))
            self._data["adaptive"] = bool(adaptive)
            self._data["updated_at"] = time.time()

    def update(self, **fields: object) -> None:
        with self._lock:
            for key, value in fields.items():
                if key not in self._data:
                    raise KeyError(f"Неизвестное поле статуса: {key}")
                self._data[key] = value
            self._data["updated_at"] = time.time()

    def snapshot(self) -> StatusSnapshot:
        with self._lock:
            return StatusSnapshot(**self._data)

    def task_started(self) -> None:
        with self._lock:
            self._data["active_threads"] += 1
            self._data["updated_at"] = time.time()

    def task_finished(self) -> None:
        with self._lock:
            self._data["active_threads"] = max(0, self._data["active_threads"] - 1)
            self._data["updated_at"] = time.time()

    def op_started(self, kind: str) -> None:
        self._change_op(kind, 1)

    def op_finished(self, kind: str) -> None:
        self._change_op(kind, -1)

    def _change_op(self, kind: str, delta: int) -> None:
        key = {
            "upload": "active_uploads",
            "download": "active_downloads",
            "delete": "active_deletes",
        }.get(kind)
        if key is None:
            return
        with self._lock:
            self._data[key] = max(0, self._data[key] + delta)
            self._data["updated_at"] = time.time()

    def file_done(self) -> None:
        with self._lock:
            self._data["files_done"] += 1
            self._data["updated_at"] = time.time()

    def add_integrity(self, *, meta: int = 0, md5: int = 0, mismatch: int = 0) -> None:
        with self._lock:
            self._data["checked_meta"] += meta
            self._data["checked_md5"] += md5
            self._data["md5_mismatches"] += mismatch
            self._data["updated_at"] = time.time()


COLOR_OK = "#15803d"
COLOR_WORK = "#1d4ed8"
COLOR_WARN = "#b45309"
COLOR_ERROR = "#b91c1c"

_PHASE_ACTIVITY = {
    "starting": "Запуск синхронизации",
    "scanning_local": "Сканирую локальные файлы",
    "scanning_remote": "Получаю список файлов с Диска",
    "syncing": "Синхронизация файлов",
    "waiting": "Ожидание изменений",
    "debounce": "Обнаружены изменения — пауза затишья",
    "stopping": "Остановка синхронизации",
    "stopped": "Синхронизация остановлена",
    "error": "Ошибка синхронизации",
    "reconcile_done": "Сверка завершена",
}


@dataclass(frozen=True)
class StatusView:
    """Готовые строки для панели статуса GUI."""

    header: str
    color: str
    activity: str
    detail: str


def _threads_text(snap: StatusSnapshot) -> str:
    max_threads = max(1, int(snap.max_threads))
    active = max(0, int(snap.active_threads))
    if max_threads <= 1:
        mode = "фиксированный режим, 1 поток"
    elif snap.adaptive:
        target = max(0, int(snap.target_threads))
        if target > 0:
            mode = f"адаптивный режим, текущее окно {target}"
        else:
            mode = f"адаптивный режим, максимум {max_threads}"
    else:
        mode = "фиксированный режим"
    return f"Потоки: используется {active} из {max_threads} ({mode})"


def build_status_view(
    running: bool,
    snap: StatusSnapshot | None,
    *,
    stopping: bool = False,
    stopped_by_user: bool = False,
) -> StatusView:
    """Сформировать понятный статус: что идёт, сколько потоков и почему простой."""
    if stopping:
        activity = (snap.activity if snap and snap.activity else "Остановка синхронизации")
        reason = "остановка по запросу пользователя; текущие операции прерываются"
        if snap is not None and snap.reason:
            reason = snap.reason
        return StatusView(
            "… Останавливаю синхронизацию", COLOR_WARN, activity,
            f"Почему сейчас нет операций: {reason}.",
        )

    if not running:
        phase = snap.phase if snap is not None else "stopped"
        if snap is not None and phase == "error":
            activity = snap.activity or _PHASE_ACTIVITY["error"]
            reason = snap.reason or "подробности в журнале"
            detail = (
                f"Почему сейчас нет операций: {reason}.\n{_threads_text(snap)}"
            )
            return StatusView("● Ошибка синхронизации", COLOR_ERROR, activity, detail)
        if stopped_by_user or (snap is not None and phase == "stopped"):
            reason = (
                "остановлена пользователем — нажмите «Сохранить и запустить "
                "синхронизацию», чтобы возобновить"
            )
        else:
            reason = (
                "нажмите «Сохранить и запустить синхронизацию», чтобы начать"
            )
        return StatusView(
            "○ Синхронизация не запущена", COLOR_WARN,
            "Синхронизация не запущена",
            f"Почему сейчас нет операций: {reason}.",
        )

    phase = snap.phase if snap is not None else "starting"
    if snap is not None:
        activity = snap.activity or _PHASE_ACTIVITY.get(
            phase, "Синхронизация работает"
        )
    else:
        activity = _PHASE_ACTIVITY["starting"]

    if phase == "error":
        header, color = "● Ошибка синхронизации", COLOR_ERROR
    elif phase in ("starting", "scanning_local", "scanning_remote", "syncing"):
        header, color = "● Синхронизация работает", COLOR_WORK
    else:
        header, color = "● Синхронизация работает", COLOR_OK

    if snap is None:
        return StatusView(header, color, activity, "Подготовка к первой сверке…")

    lines = [_threads_text(snap)]
    progress: list[str] = []
    if snap.files_total > 0:
        progress.append(f"файлов {snap.files_done} из {snap.files_total}")
    ops: list[str] = []
    if snap.active_uploads:
        ops.append(f"загрузок {snap.active_uploads}")
    if snap.active_downloads:
        ops.append(f"скачиваний {snap.active_downloads}")
    if snap.active_deletes:
        ops.append(f"удалений {snap.active_deletes}")
    if ops:
        progress.append("сейчас: " + ", ".join(ops))
    if progress:
        lines.append("; ".join(progress))
    if snap.folder:
        lines.append(f"Папка: {snap.folder}")
    if snap.checked_meta or snap.checked_md5 or snap.md5_mismatches:
        integrity = (
            f"Проверка целостности: по метаданным {snap.checked_meta}, "
            f"по MD5 {snap.checked_md5}"
        )
        if snap.md5_mismatches:
            integrity += f", расхождений {snap.md5_mismatches}"
        lines.append(integrity)
    if snap.reason:
        if phase in ("waiting", "debounce") or snap.active_threads == 0:
            lines.append(f"Почему сейчас нет операций: {snap.reason}.")
        else:
            lines.append(f"Причина паузы: {snap.reason}.")
    elif snap.active_threads == 0 and phase in (
        "starting", "scanning_local", "scanning_remote",
    ):
        lines.append(
            "Почему сейчас нет операций: идёт подготовка/сканирование, "
            "операции с файлами начнутся после него."
        )
    return StatusView(header, color, activity, "\n".join(lines))
