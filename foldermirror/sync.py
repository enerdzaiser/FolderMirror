"""Движок двусторонней синхронизации локальных папок с Яндекс Диском."""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import threading
import time
from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .api import (
    DiskApiError,
    SyncCancelled,
    YandexDiskClient,
    _looks_like_path_missing,
)
from .config import Config, FolderMapping
from .state import StateStore
from .status import SyncStatus

log = logging.getLogger(__name__)

CHUNK = 1024 * 256
LARGE_FILE_BYTES = 50 * 1024 * 1024
FAST_TASK_SECONDS = 2.0
SLOW_TASK_SECONDS = 10.0


class IntegrityError(Exception):
    """Скачанный файл не прошёл проверку целостности."""


class AdaptiveConcurrency:
    """Адаптивное окно параллельных операций.

    Включённая адаптация стартует с 2 потоков и повышает окно на 1 после
    каждой быстрой операции (до 2 секунд, не выше max_workers). Файл больше
    50 МБ или операция дольше 10 секунд переводят окно в 1, чтобы дать
    большому файлу всю полосу.
    """

    def __init__(self, max_workers: int, enabled: bool = True):
        self.max_workers = max(1, int(max_workers))
        self.enabled = bool(enabled) and self.max_workers > 1
        self.target = min(2, self.max_workers) if self.enabled else self.max_workers

    def on_large_file(self) -> None:
        if self.enabled:
            self.target = 1

    def on_slow_active(self) -> None:
        if self.enabled:
            self.target = 1

    def on_finish(self, duration: float, size: int) -> None:
        if not self.enabled:
            return
        if size > LARGE_FILE_BYTES or duration > SLOW_TASK_SECONDS:
            self.target = 1
            return
        if duration <= FAST_TASK_SECONDS:
            if self.target < self.max_workers:
                self.target += 1


@dataclass
class LocalFile:
    rel: str
    path: Path
    size: int
    mtime_ns: int


@dataclass
class RemoteFile:
    rel: str
    size: int
    md5: str | None
    modified: str | None


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def md5_file(path: Path, cancel_event: Any = None) -> str | None:
    h = hashlib.md5()
    try:
        with path.open("rb") as fh:
            while True:
                if cancel_event is not None and cancel_event.is_set():
                    raise SyncCancelled("Синхронизация остановлена")
                chunk = fh.read(CHUNK)
                if not chunk:
                    break
                h.update(chunk)
    except OSError as exc:
        log.warning("Не удалось прочитать %s: %s", path, exc)
        return None
    return h.hexdigest()


def conflict_rel(rel: str, when: datetime | None = None) -> str:
    when = when or datetime.now()
    p = Path(rel)
    stamp = when.strftime("%Y-%m-%d %H-%M-%S")
    name = f"{p.stem} (конфликт {stamp}){p.suffix}"
    parent = p.parent.as_posix()
    return name if parent in ("", ".") else f"{parent}/{name}"


class SyncEngine:
    def __init__(
        self,
        cfg: Config,
        client: YandexDiskClient,
        state: StateStore,
        max_upload_mb: float | None = None,
    ):
        self.cfg = cfg
        self.client = client
        self.state = state
        self._max_upload_override = max_upload_mb
        self._ensured_dirs: set[str] = set()
        self._dir_lock = threading.RLock()
        self.status = SyncStatus(
            max_threads=self.parallel_workers, adaptive=self.adaptive_threads
        )

    @property
    def max_upload_mb(self) -> float:
        if self._max_upload_override is not None:
            return self._max_upload_override
        return self.cfg.max_upload_size_mb

    @property
    def parallel_workers(self) -> int:
        try:
            value = int(getattr(self.cfg, "parallel_workers", 8))
        except (TypeError, ValueError):
            value = 8
        return max(1, min(value, 16))

    @property
    def adaptive_threads(self) -> bool:
        value = getattr(self.cfg, "adaptive_threads", True)
        if isinstance(value, str):
            return value.strip().lower() not in ("0", "false", "no", "off", "")
        return bool(value)

    @staticmethod
    def _rel_size(local: LocalFile | None, remote: RemoteFile | None) -> int:
        size = 0
        if local is not None:
            size = max(size, int(local.size))
        if remote is not None:
            size = max(size, int(remote.size or 0))
        return size

    # ---------- вспомогательные ----------
    @property
    def _cancel_event(self) -> Any:
        return getattr(self.client, "cancel_event", None)

    def _check_cancelled(self) -> None:
        ev = self._cancel_event
        if ev is not None and ev.is_set():
            raise SyncCancelled("Синхронизация остановлена")

    @staticmethod
    def mapping_key(m: FolderMapping) -> str:
        local = os.path.normcase(os.path.abspath(os.path.expanduser(m.local)))
        return f"{local}|{m.remote.strip('/')}"

    def _remote_base(self, m: FolderMapping) -> str:
        return self.cfg.remote_for(m)

    def _ensure_remote_parent(self, base: str, rel: str) -> None:
        parts = rel.split("/")[:-1]
        with self._dir_lock:
            cur = base
            self._ensure_remote_dir(cur)
            for part in parts:
                cur = f"{cur}/{part}"
                self._ensure_remote_dir(cur)

    def _ensure_remote_dir(self, path: str) -> None:
        if path in self._ensured_dirs:
            return
        self._check_cancelled()
        self.client.ensure_dir(path)
        self._ensured_dirs.add(path)

    def _forget_dirs(self, base: str) -> None:
        """Сбросить кэш созданных папок под base (например, после удаления на Диске)."""
        base = base.rstrip("/")
        prefix = base + "/"
        self._ensured_dirs = {
            p for p in self._ensured_dirs if not (p == base or p.startswith(prefix))
        }

    def _upload_too_big(self, size: int, rel: str) -> bool:
        if self.max_upload_mb and size > self.max_upload_mb * 1024 * 1024:
            log.warning(
                "Пропуск %s: размер %.2f МБ больше лимита %.2f МБ",
                rel, size / (1024 * 1024), self.max_upload_mb,
            )
            return True
        return False

    # ---------- сканирование ----------
    def _scan_local(self, root: Path) -> dict[str, LocalFile]:
        result: dict[str, LocalFile] = {}
        if not root.exists():
            log.error("Локальная папка не найдена: %s", root)
            return result
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            self._check_cancelled()
            cur = Path(dirpath)
            rel_dir = cur.relative_to(root).as_posix()
            rel_dir = "" if rel_dir == "." else rel_dir

            kept_dirs = []
            for d in dirnames:
                rel = f"{rel_dir}/{d}" if rel_dir else d
                if self.cfg.is_excluded(rel, True):
                    continue
                kept_dirs.append(d)
            dirnames[:] = kept_dirs

            for fname in filenames:
                rel = f"{rel_dir}/{fname}" if rel_dir else fname
                if self.cfg.is_excluded(rel, False):
                    continue
                path = cur / fname
                try:
                    st = path.stat()
                except OSError:
                    continue
                if not path.is_file():
                    continue
                result[rel] = LocalFile(rel=rel, path=path, size=st.st_size,
                                        mtime_ns=st.st_mtime_ns)
        return result

    def _scan_remote(self, base: str) -> dict[str, RemoteFile]:
        result: dict[str, RemoteFile] = {}

        def walk(rel_dir: str) -> None:
            path = f"{base}/{rel_dir}" if rel_dir else base
            for item in self.client.list_dir(path):
                name = item.get("name") or ""
                rel = f"{rel_dir}/{name}" if rel_dir else name
                if not name:
                    continue
                if item.get("type") == "dir":
                    if not self.cfg.is_excluded(rel, True):
                        walk(rel)
                elif item.get("type") == "file":
                    if self.cfg.is_excluded(rel, False):
                        continue
                    result[rel] = RemoteFile(
                        rel=rel,
                        size=int(item.get("size") or 0),
                        md5=(item.get("md5") or None),
                        modified=item.get("modified"),
                    )

        walk("")
        return result

    # ---------- элементарные операции ----------
    def _record(self, key: str, rel: str, path: Path, remote_md5: str | None,
                remote_modified: str | None, local_md5: str | None = None) -> None:
        st = path.stat()
        md5 = local_md5 or md5_file(path, self._cancel_event)
        self.state.upsert(
            key, rel, st.st_size, st.st_mtime_ns, md5,
            remote_md5 or md5, remote_modified, now_iso(),
        )

    def _push(self, key: str, base: str, local: LocalFile,
              local_md5: str | None = None) -> bool:
        if self._upload_too_big(local.size, local.rel):
            return False
        remote_path = f"{base}/{local.rel}"
        md5 = local_md5 or md5_file(local.path, self._cancel_event)
        self._ensure_remote_parent(base, local.rel)
        self.status.op_started("upload")
        try:
            try:
                self.client.upload_file(local.path, remote_path)
            except DiskApiError as exc:
                if exc.status != 409 or not _looks_like_path_missing(exc):
                    raise
                # Кэш папок устарел (например, папку удалили на Диске) — создаём заново.
                with self._dir_lock:
                    self._forget_dirs(base)
                    self._ensure_remote_parent(base, local.rel)
                self.client.upload_file(local.path, remote_path)
        finally:
            self.status.op_finished("upload")
        # MD5 загруженного файла совпадает с локальным, поэтому лишний
        # запрос метаданных после каждой загрузки не нужен. Целостность
        # загруженной копии подтвердится при следующей сверке с Диском.
        self._record(key, local.rel, local.path, md5, None, md5)
        log.info("Загружено на Диск: %s (MD5 %s)", local.rel, md5)
        return True

    def _pull(self, key: str, base: str, local_root: Path, rel: str,
              remote: RemoteFile) -> None:
        target = local_root / Path(rel)
        self.status.op_started("download")
        try:
            self.client.download_file(f"{base}/{rel}", target)
        finally:
            self.status.op_finished("download")
        local_md5 = md5_file(target, self._cancel_event)
        if remote.md5:
            expected = remote.md5.lower()
            actual = (local_md5 or "").lower()
            if actual != expected:
                self.status.add_integrity(md5=1, mismatch=1)
                log.error(
                    "Проверка целостности: %s — MD5 скачанного файла НЕ совпадает "
                    "(ожидался %s, получен %s)",
                    rel, expected, actual or "н/д",
                )
                try:
                    target.unlink()
                except OSError:
                    pass
                raise IntegrityError(f"скачанный файл {rel} повреждён (MD5 не совпадает)")
            self.status.add_integrity(md5=1)
            log.info("Проверка целостности: %s — MD5 скачанного файла совпадает", rel)
        else:
            actual_size = target.stat().st_size if target.exists() else -1
            if remote.size and actual_size != remote.size:
                self.status.add_integrity(meta=1, mismatch=1)
                log.error(
                    "Проверка целостности: %s — размер скачанного файла НЕ совпадает "
                    "(ожидался %d, получен %d)",
                    rel, remote.size, actual_size,
                )
                try:
                    target.unlink()
                except OSError:
                    pass
                raise IntegrityError(
                    f"скачанный файл {rel} повреждён (размер не совпадает)"
                )
            self.status.add_integrity(meta=1)
            if remote.size:
                log.info(
                    "Проверка целостности: %s — MD5 с Диска не указан, "
                    "размер скачанного файла совпадает",
                    rel,
                )
            else:
                log.info(
                    "Проверка целостности: %s — MD5 и размер с Диска не указаны, "
                    "проверка недоступна",
                    rel,
                )
        self._record(key, rel, target, remote.md5 or local_md5, remote.modified, local_md5)
        log.info("Скачано с Диска: %s", rel)

    def _delete_local(self, key: str, local_root: Path, rel: str) -> None:
        target = local_root / Path(rel)
        self.status.op_started("delete")
        try:
            try:
                target.unlink()
                log.info("Удалён локально: %s", rel)
            except FileNotFoundError:
                pass
            self.state.delete(key, rel)
        finally:
            self.status.op_finished("delete")

    def _delete_remote(self, key: str, base: str, rel: str) -> None:
        self.status.op_started("delete")
        try:
            self.client.delete(f"{base}/{rel}")
            self.state.delete(key, rel)
            log.info("Удалён на Диске: %s", rel)
        finally:
            self.status.op_finished("delete")

    # ---------- сравнение ----------
    def _same_content(self, local: LocalFile, remote: RemoteFile) -> bool:
        if local.size != remote.size:
            self.status.add_integrity(meta=1, mismatch=1)
            log.info(
                "Проверка целостности: %s — размеры различаются "
                "(локально %d, на Диске %d)",
                local.rel, local.size, remote.size,
            )
            return False
        if not remote.md5:
            self.status.add_integrity(meta=1, mismatch=1)
            log.info(
                "Проверка целостности: %s — MD5 с Диска не указан, "
                "подтвердить целостность нельзя",
                local.rel,
            )
            return False
        local_md5 = md5_file(local.path, self._cancel_event)
        same = local_md5 is not None and local_md5.lower() == remote.md5.lower()
        self.status.add_integrity(md5=1, mismatch=0 if same else 1)
        if same:
            log.info("Проверка целостности: %s — MD5 совпадает", local.rel)
        else:
            log.info(
                "Проверка целостности: %s — MD5 не совпадает (локально %s, на Диске %s)",
                local.rel, local_md5 or "н/д", remote.md5,
            )
        return same

    @staticmethod
    def _remote_changed(remote: RemoteFile, st: dict[str, Any]) -> bool:
        if remote.md5 and st.get("remote_md5"):
            return remote.md5.lower() != str(st["remote_md5"]).lower()
        if remote.modified and st.get("remote_modified"):
            return remote.modified != st["remote_modified"]
        return remote.size != int(st["local_size"])

    @staticmethod
    def _local_changed(local: LocalFile, st: dict[str, Any]) -> bool:
        return (
            local.size != int(st["local_size"])
            or local.mtime_ns != int(st["local_mtime"])
        )

    # ---------- конфликты ----------
    def _conflict(self, key: str, base: str, local_root: Path, local: LocalFile,
                  remote: RemoteFile) -> str:
        policy = self.cfg.conflict_policy
        if policy == "local":
            local_wins = True
        elif policy == "remote":
            local_wins = False
        else:
            ldt = datetime.fromtimestamp(local.mtime_ns / 1e9, tz=timezone.utc)
            rdt = parse_dt(remote.modified) or datetime.fromtimestamp(0, tz=timezone.utc)
            local_wins = ldt >= rdt

        crel = conflict_rel(local.rel)
        c_local_path = local_root / Path(crel)

        if local_wins:
            log.warning("Конфликт %s: побеждает локальная версия", local.rel)
            # сохраняем удалённую версию как конфликтную копию (локально и на Диске)
            self.client.download_file(f"{base}/{local.rel}", c_local_path)
            cst = c_local_path.stat()
            c_local = LocalFile(rel=crel, path=c_local_path, size=cst.st_size,
                                mtime_ns=cst.st_mtime_ns)
            if self._push(key, base, c_local):
                log.info("  сохранена копия удалённой версии: %s", crel)
            self._push(key, base, local)
            return "conflict_local"

        log.warning("Конфликт %s: побеждает версия с Диска", local.rel)
        c_local_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            shutil.copy2(local.path, c_local_path)
        except OSError as exc:
            log.error("Не удалось сохранить конфликтную копию %s: %s", local.rel, exc)
        else:
            cst = c_local_path.stat()
            c_local = LocalFile(rel=crel, path=c_local_path, size=cst.st_size,
                                mtime_ns=cst.st_mtime_ns)
            if self._push(key, base, c_local):
                log.info("  сохранена копия локальной версии: %s", crel)
        self._pull(key, base, local_root, local.rel, remote)
        return "conflict_remote"

    # ---------- основной проход ----------
    def _sync_one_safe(self, key: str, base: str, local_root: Path, rel: str,
                       local: dict[str, LocalFile], remote: dict[str, RemoteFile],
                       saved: dict[str, dict[str, Any]]) -> str:
        self.status.task_started()
        try:
            return self._sync_one(key, base, local_root, rel,
                                  local.get(rel), remote.get(rel), saved.get(rel))
        finally:
            self.status.task_finished()

    def reconcile(self, m: FolderMapping) -> Counter:
        local_root = Path(os.path.abspath(os.path.expanduser(m.local)))
        base = self._remote_base(m)
        key = self.mapping_key(m)
        counts: Counter = Counter()
        workers = self.parallel_workers
        adaptive = self.adaptive_threads

        self.status.update(
            phase="scanning_local", activity="Сканирую локальные файлы",
            reason="", folder=str(local_root), active_threads=0,
            target_threads=0, max_threads=workers, adaptive=adaptive,
            active_uploads=0, active_downloads=0, active_deletes=0,
            files_done=0, files_total=0, checked_meta=0, checked_md5=0,
            md5_mismatches=0,
        )
        with self._dir_lock:
            self._forget_dirs(base)
        local = self._scan_local(local_root)
        self.status.update(
            phase="scanning_remote",
            activity="Получаю список файлов с Диска",
        )
        remote = self._scan_remote(base)
        saved = self.state.all_for(key)
        rels = sorted(set(local) | set(remote) | set(saved))
        sequential = workers <= 1 or len(rels) <= 1
        self.status.update(
            phase="syncing" if rels else "reconcile_done",
            activity="Проверка целостности и сверка файлов",
            reason="", files_total=len(rels), files_done=0,
            target_threads=1 if rels and sequential else 0,
        )

        if sequential:
            for rel in rels:
                self._check_cancelled()
                try:
                    action = self._sync_one_safe(
                        key, base, local_root, rel, local, remote, saved
                    )
                    counts[action] += 1
                    self.status.file_done()
                except SyncCancelled:
                    raise
                except IntegrityError:
                    counts["errors"] += 1
                    self.status.file_done()
                except DiskApiError as exc:
                    counts["errors"] += 1
                    self.status.file_done()
                    log.error("Ошибка синхронизации %s: %s", rel, exc)
                    log.debug("Подробности ошибки %s", rel, exc_info=True)
                except Exception as exc:  # noqa: BLE001 - один файл не должен ронять проход
                    counts["errors"] += 1
                    self.status.file_done()
                    log.exception("Ошибка синхронизации %s: %s", rel, exc)
        else:
            limiter = AdaptiveConcurrency(workers, enabled=adaptive)
            self.status.update(target_threads=limiter.target)
            pending: deque[tuple[str, int]] = deque(
                (rel, self._rel_size(local.get(rel), remote.get(rel)))
                for rel in rels
            )
            if adaptive:
                # Мелкие файлы обрабатываются первыми на высокой параллельности,
                # крупные — в конце, по одному, получая всю доступную полосу.
                pending = deque(sorted(pending, key=lambda item: (item[1], item[0])))
            cancelled = False
            last_target = limiter.target
            active: dict[Any, tuple[str, float, int]] = {}
            with ThreadPoolExecutor(max_workers=workers,
                                    thread_name_prefix="FolderMirrorSync") as executor:
                try:
                    while pending or active:
                        if self._cancel_event is not None and self._cancel_event.is_set():
                            cancelled = True
                            break
                        now = time.monotonic()
                        if adaptive and any(
                            now - started > SLOW_TASK_SECONDS
                            for _rel, started, _size in active.values()
                        ):
                            # Одна из операций явно затянулась — перестаём
                            # запускать новые, пока она не получит полосу.
                            limiter.on_slow_active()

                        while pending and len(active) < limiter.target:
                            rel, size = pending[0]
                            if adaptive and size > LARGE_FILE_BYTES:
                                limiter.on_large_file()
                                if active:
                                    break  # большой файл пойдёт один
                            pending.popleft()
                            fut = executor.submit(
                                self._sync_one_safe, key, base, local_root,
                                rel, local, remote, saved
                            )
                            active[fut] = (rel, time.monotonic(), size)
                            if adaptive and size > LARGE_FILE_BYTES:
                                break

                        if limiter.target != last_target:
                            last_target = limiter.target
                            self.status.update(target_threads=last_target)

                        if not active:
                            if not pending:
                                break
                            continue

                        done, _ = wait(list(active), timeout=0.1,
                                       return_when=FIRST_COMPLETED)
                        for fut in done:
                            rel, started, size = active.pop(fut)
                            duration = max(0.0, time.monotonic() - started)
                            try:
                                action = fut.result()
                            except SyncCancelled:
                                cancelled = True
                                continue
                            except IntegrityError:
                                counts["errors"] += 1
                                self.status.file_done()
                            except DiskApiError as exc:
                                counts["errors"] += 1
                                self.status.file_done()
                                log.error("Ошибка синхронизации %s: %s", rel, exc)
                                log.debug("Подробности ошибки %s", rel, exc_info=True)
                            except Exception as exc:  # noqa: BLE001
                                counts["errors"] += 1
                                self.status.file_done()
                                log.exception("Ошибка синхронизации %s: %s", rel, exc)
                            else:
                                counts[action] += 1
                                self.status.file_done()
                            limiter.on_finish(duration, size)
                        if cancelled:
                            break
                finally:
                    if cancelled:
                        for fut in active:
                            fut.cancel()
            if cancelled:
                raise SyncCancelled("Синхронизация остановлена")

        snap = self.status.snapshot()
        action_keys = (
            "uploaded", "downloaded", "deleted_local", "deleted_remote",
            "conflict_local", "conflict_remote",
        )
        has_changes = any(counts[k] for k in action_keys)
        if has_changes or counts["errors"]:
            log.info(
                "Папка %s: загружено %d, скачано %d, удалено(лок./Диск) %d/%d, "
                "конфликты %d, ошибки %d",
                m.local, counts["uploaded"], counts["downloaded"],
                counts["deleted_local"], counts["deleted_remote"],
                counts["conflict_local"] + counts["conflict_remote"], counts["errors"],
            )
        suffix = ""
        if not has_changes and not counts["errors"]:
            if counts["skipped"]:
                suffix = " — изменений нет (часть файлов пропущена по лимиту)"
            else:
                suffix = " — изменений нет"
        log.info(
            "Проверка целостности [%s]: файлов %d, по метаданным %d, "
            "по MD5 %d, расхождений %d%s",
            m.local, len(rels), snap.checked_meta, snap.checked_md5,
            snap.md5_mismatches, suffix,
        )
        self.status.update(
            phase="reconcile_done", activity="Сверка завершена",
            reason="изменений нет" if not has_changes and not counts["errors"] else "",
            active_threads=0, target_threads=0, active_uploads=0,
            active_downloads=0, active_deletes=0,
        )
        return counts

    def _sync_one(
        self,
        key: str,
        base: str,
        local_root: Path,
        rel: str,
        l: LocalFile | None,
        r: RemoteFile | None,
        s: dict[str, Any] | None,
    ) -> str:
        # --- оба файла на месте ---
        if l and r:
            if s is None:
                if self._same_content(l, r):
                    self._record(key, rel, l.path, r.md5, r.modified)
                    return "none"
                return self._conflict(key, base, local_root, l, r)

            l_changed = self._local_changed(l, s)
            r_changed = self._remote_changed(r, s)
            if not l_changed and not r_changed:
                self.status.add_integrity(meta=1)
                return "none"
            if l_changed and not r_changed:
                return "uploaded" if self._push(key, base, l) else "skipped"
            if r_changed and not l_changed:
                self._pull(key, base, local_root, rel, r)
                return "downloaded"
            if self._same_content(l, r):
                self._record(key, rel, l.path, r.md5, r.modified)
                return "none"
            return self._conflict(key, base, local_root, l, r)

        # --- только локально ---
        if l and not r:
            if s is None or self._local_changed(l, s):
                return "uploaded" if self._push(key, base, l) else "skipped"
            if self.cfg.sync_deletions:
                self._delete_local(key, local_root, rel)
                return "deleted_local"
            return "uploaded" if self._push(key, base, l) else "skipped"

        # --- только на Диске ---
        if r and not l:
            if s is None:
                self._pull(key, base, local_root, rel, r)
                return "downloaded"
            if self._remote_changed(r, s):
                self._pull(key, base, local_root, rel, r)
                return "downloaded"
            if self.cfg.sync_deletions:
                self._delete_remote(key, base, rel)
                return "deleted_remote"
            self._pull(key, base, local_root, rel, r)
            return "downloaded"

        # --- нигде нет, только в состоянии ---
        self.state.delete(key, rel)
        return "none"
