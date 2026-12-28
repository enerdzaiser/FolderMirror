"""Тесты движка синхронизации с поддельным клиентом Яндекс Диска."""

from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from foldermirror.api import NotFoundError, SyncCancelled
from foldermirror.config import Config, FolderMapping, load_config, save_config
from foldermirror.state import StateStore
from foldermirror.sync import (
    FAST_TASK_SECONDS,
    LARGE_FILE_BYTES,
    SLOW_TASK_SECONDS,
    AdaptiveConcurrency,
    SyncEngine,
    conflict_rel,
)
from foldermirror.watcher import FolderMirrorService


def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


class FakeDiskClient:
    """Минимальная имитация YandexDiskClient в памяти."""

    def __init__(self) -> None:
        self.files: dict[str, dict] = {}
        self.dirs: set[str] = set()
        self._clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._lock = threading.RLock()

    def _next_ts(self) -> str:
        self._clock = self._clock.replace(second=self._clock.second + 1) if self._clock.second < 59 \
            else self._clock.replace(minute=self._clock.minute + 1, second=0)
        return self._clock.isoformat()

    def _parent(self, path: str) -> str:
        return path.rsplit("/", 1)[0]

    def _name(self, path: str) -> str:
        return path.rsplit("/", 1)[-1]

    def put_remote(self, path: str, data: bytes, modified: str | None = None) -> None:
        with self._lock:
            self.files[path] = {
                "data": data,
                "md5": _md5(data),
                "modified": modified or self._next_ts(),
            }
            parent = self._parent(path)
            while parent.startswith("disk:"):
                self.dirs.add(parent)
                if parent == "disk:":
                    break
                parent = self._parent(parent)

    # --- интерфейс YandexDiskClient ---
    def get_meta(self, path: str):
        with self._lock:
            if path in self.files:
                f = self.files[path]
                return {"name": self._name(path), "path": path, "type": "file",
                        "size": len(f["data"]), "md5": f["md5"], "modified": f["modified"]}
            if path in self.dirs:
                return {"name": self._name(path), "path": path, "type": "dir"}
            return None

    def list_dir(self, path: str):
        prefix = path.rstrip("/") + "/"
        entries: dict[str, dict] = {}
        with self._lock:
            for fpath, f in self.files.items():
                if fpath.startswith(prefix):
                    rest = fpath[len(prefix):]
                    if "/" not in rest:
                        entries[rest] = {"name": rest, "path": fpath, "type": "file",
                                         "size": len(f["data"]), "md5": f["md5"],
                                         "modified": f["modified"]}
            for d in self.dirs:
                if d.startswith(prefix):
                    rest = d[len(prefix):]
                    if rest and "/" not in rest and rest not in entries:
                        entries[rest] = {"name": rest, "path": d, "type": "dir"}
        return list(entries.values())

    def ensure_dir(self, path: str) -> None:
        with self._lock:
            cur = path
            while cur.startswith("disk:"):
                self.dirs.add(cur)
                if cur == "disk:":
                    break
                cur = self._parent(cur)

    def upload_file(self, local_path: Path, remote_path: str) -> None:
        with self._lock:
            assert remote_path in self.files or self._parent(remote_path) in self.dirs, (
                f"нет родительской папки для {remote_path}"
            )
        self.put_remote(remote_path, Path(local_path).read_bytes())

    def download_file(self, remote_path: str, local_path: Path) -> None:
        with self._lock:
            if remote_path not in self.files:
                raise NotFoundError(404, "not found")
            data = self.files[remote_path]["data"]
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_bytes(data)

    def delete(self, path: str, permanently: bool = True) -> None:
        with self._lock:
            self.files.pop(path, None)
            for f in [p for p in self.files if p.startswith(path + "/")]:
                self.files.pop(f, None)
            for d in [d for d in self.dirs if d == path or d.startswith(path + "/")]:
                self.dirs.discard(d)


class SyncEngineTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.local_root = self.tmp / "local"
        self.local_root.mkdir()
        self.remote = FakeDiskClient()
        self.state = StateStore(self.tmp / "state.db")
        self.remote_root = "disk:/TestRoot"
        self.base = "disk:/TestRoot/Docs"
        self.remote.ensure_dir(self.base)
        self.cfg = Config(remote_root=self.remote_root,
                          folders=[FolderMapping(local=str(self.local_root), remote="Docs")])
        self.engine = SyncEngine(self.cfg, self.remote, self.state)

    def tearDown(self) -> None:
        self.state.close()
        self._tmp.cleanup()

    def reconcile(self):
        return self.engine.reconcile(self.cfg.folders[0])

    def write_local(self, rel: str, data: bytes, mtime: float | None = None) -> Path:
        p = self.local_root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        if mtime is not None:
            os.utime(p, (mtime, mtime))
        return p

    # --- тесты ---
    def test_initial_upload_and_download(self):
        self.write_local("a.txt", b"hello")
        self.write_local("sub/b.txt", b"world")
        self.remote.put_remote(f"{self.base}/from_disk.txt", b"remote")
        self.reconcile()
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"hello")
        self.assertEqual(self.remote.files[f"{self.base}/sub/b.txt"]["data"], b"world")
        self.assertEqual((self.local_root / "from_disk.txt").read_bytes(), b"remote")
        # повторный проход ничего не меняет
        counts = self.reconcile()
        self.assertEqual(sum(v for k, v in counts.items() if k != "none"), 0, counts)

    def test_local_modify_uploaded(self):
        p = self.write_local("a.txt", b"v1")
        self.reconcile()
        p.write_bytes(b"v2 longer")
        self.reconcile()
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"v2 longer")

    def test_remote_modify_downloaded(self):
        self.write_local("a.txt", b"v1")
        self.reconcile()
        self.remote.put_remote(f"{self.base}/a.txt", b"remote v2")
        self.reconcile()
        self.assertEqual((self.local_root / "a.txt").read_bytes(), b"remote v2")
        self.assertEqual(self.reconcile()["downloaded"], 0)

    def test_local_delete_removes_remote(self):
        p = self.write_local("a.txt", b"v1")
        self.reconcile()
        p.unlink()
        self.reconcile()
        self.assertNotIn(f"{self.base}/a.txt", self.remote.files)

    def test_remote_delete_removes_local(self):
        self.write_local("a.txt", b"v1")
        self.reconcile()
        self.remote.delete(f"{self.base}/a.txt")
        self.reconcile()
        self.assertFalse((self.local_root / "a.txt").exists())

    def test_keep_local_when_sync_deletions_disabled(self):
        self.cfg.sync_deletions = False
        p = self.write_local("a.txt", b"v1")
        self.write_local("b.txt", b"b")
        self.reconcile()
        p.unlink()
        self.remote.delete(f"{self.base}/b.txt")
        self.reconcile()
        self.assertEqual((self.local_root / "a.txt").read_bytes(), b"v1")
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"v1")
        self.assertEqual((self.local_root / "b.txt").read_bytes(), b"b")

    def test_excluded_not_synced(self):
        self.write_local(".git/config", b"git")
        self.write_local("~$doc.docx", b"tmp")
        self.write_local("ok.txt", b"ok")
        self.reconcile()
        self.assertEqual(list(p for p in self.remote.files if p.startswith(self.base)),
                         [f"{self.base}/ok.txt"])

    def test_conflict_local_wins_creates_copy(self):
        self.cfg.conflict_policy = "local"
        self.write_local("a.txt", b"local v1")
        self.reconcile()
        self.write_local("a.txt", b"local v2", mtime=time.time() + 100)
        self.remote.put_remote(f"{self.base}/a.txt", b"remote v2")
        counts = self.reconcile()
        self.assertEqual(counts["conflict_local"], 1)
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"local v2")
        copies = [q for q in self.local_root.iterdir() if "конфликт" in q.name]
        self.assertEqual(len(copies), 1)
        self.assertEqual(copies[0].read_bytes(), b"remote v2")
        remote_copies = [k for k in self.remote.files if "конфликт" in k]
        self.assertEqual(len(remote_copies), 1)
        # после разрешения конфликта — тишина
        self.assertEqual(self.reconcile()["conflict_local"], 0)

    def test_conflict_remote_wins_creates_copy(self):
        self.cfg.conflict_policy = "remote"
        self.write_local("a.txt", b"local v1")
        self.reconcile()
        self.write_local("a.txt", b"local v2", mtime=time.time() + 100)
        self.remote.put_remote(f"{self.base}/a.txt", b"remote v2")
        counts = self.reconcile()
        self.assertEqual(counts["conflict_remote"], 1)
        self.assertEqual((self.local_root / "a.txt").read_bytes(), b"remote v2")
        copies = [q for q in self.local_root.iterdir() if "конфликт" in q.name]
        self.assertEqual(len(copies), 1)
        self.assertEqual(copies[0].read_bytes(), b"local v2")
        remote_copies = [k for k in self.remote.files if "конфликт" in k]
        self.assertEqual(len(remote_copies), 1)
        self.assertEqual(self.remote.files[remote_copies[0]]["data"], b"local v2")

    def test_conflict_newest_policy(self):
        self.write_local("a.txt", b"local v1", mtime=1_700_000_000)
        self.reconcile()
        # локальная версия «новее» удалённой
        old_remote = "2023-01-01T00:00:00+00:00"
        self.write_local("a.txt", b"local v2", mtime=1_800_000_000)
        self.remote.put_remote(f"{self.base}/a.txt", b"remote v2", modified=old_remote)
        self.reconcile()
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"local v2")

    def test_new_file_on_both_sides_same_content_no_conflict(self):
        self.write_local("a.txt", b"same")
        self.remote.put_remote(f"{self.base}/a.txt", b"same")
        counts = self.reconcile()
        self.assertEqual(counts["conflict_local"] + counts["conflict_remote"], 0)

    def test_same_name_different_content_new_is_conflict(self):
        self.cfg.conflict_policy = "local"
        self.write_local("a.txt", b"local")
        self.remote.put_remote(f"{self.base}/a.txt", b"remote")
        counts = self.reconcile()
        self.assertEqual(counts["conflict_local"], 1)

    def test_max_upload_size_skips_big_files(self):
        self.cfg.max_upload_size_mb = 0.001  # ~1 КБ
        self.write_local("big.bin", b"x" * 5000)
        self.write_local("small.txt", b"ok")
        counts = self.reconcile()
        self.assertEqual(counts["skipped"], 1)
        self.assertNotIn(f"{self.base}/big.bin", self.remote.files)
        self.assertIn(f"{self.base}/small.txt", self.remote.files)

    def test_local_modified_after_remote_delete_is_restored(self):
        p = self.write_local("a.txt", b"v1")
        self.reconcile()
        self.remote.delete(f"{self.base}/a.txt")
        p.write_bytes(b"v2 new local")
        self.reconcile()
        self.assertEqual(self.remote.files[f"{self.base}/a.txt"]["data"], b"v2 new local")

    def test_remote_modified_after_local_delete_is_restored(self):
        p = self.write_local("a.txt", b"v1")
        self.reconcile()
        p.unlink()
        self.remote.put_remote(f"{self.base}/a.txt", b"remote updated")
        self.reconcile()
        self.assertEqual(p.read_bytes(), b"remote updated")

    def test_nested_dirs_created_remotely(self):
        self.write_local("deep/nested/dir/file.txt", b"deep")
        self.reconcile()
        self.assertIn(f"{self.base}/deep/nested/dir/file.txt", self.remote.files)
        self.assertIn(f"{self.base}/deep/nested/dir", self.remote.dirs)

    def test_upload_recreates_remote_dirs_deleted_on_disk(self):
        p = self.write_local("deep/sub/a.txt", b"v1")
        self.reconcile()
        self.assertIn(f"{self.base}/deep/sub/a.txt", self.remote.files)
        # Папку со всем содержимым удалили на Диске, локальный файл изменился.
        self.remote.delete(self.base)
        p.write_bytes(b"v2 after dir delete")
        counts = self.reconcile()
        self.assertEqual(counts["errors"], 0, counts)
        self.assertEqual(self.remote.files[f"{self.base}/deep/sub/a.txt"]["data"],
                         b"v2 after dir delete")

    def test_parallel_uploads_run_concurrently(self):
        self.cfg.parallel_workers = 3
        self.cfg.adaptive_threads = False
        for i in range(3):
            self.write_local(f"p{i}.txt", b"parallel")
        barrier = threading.Barrier(3, timeout=3)
        original_upload = self.remote.upload_file

        def slow_upload(local_path: Path, remote_path: str) -> None:
            barrier.wait()  # все 3 потока должны дойти сюда одновременно
            time.sleep(0.05)
            original_upload(local_path, remote_path)

        self.remote.upload_file = slow_upload  # type: ignore[method-assign]
        counts = self.reconcile()
        self.assertEqual(counts["uploaded"], 3, counts)
        self.assertEqual(counts["errors"], 0, counts)
        for i in range(3):
            self.assertIn(f"{self.base}/p{i}.txt", self.remote.files)

    def test_adaptive_concurrency_controller(self):
        self.assertEqual(LARGE_FILE_BYTES, 50 * 1024 * 1024)
        self.assertEqual(SLOW_TASK_SECONDS, 10.0)
        self.assertEqual(FAST_TASK_SECONDS, 2.0)

        ctl = AdaptiveConcurrency(4, enabled=True)
        self.assertEqual(ctl.target, 2)
        for _ in range(5):
            ctl.on_finish(0.1, 10)
        self.assertEqual(ctl.target, 4)

        ctl.on_slow_active()
        self.assertEqual(ctl.target, 1)
        self.assertEqual(ctl.on_finish(0.1, 10), None)
        self.assertEqual(ctl.target, 2)
        # граница быстрой операции: 2 с ещё повышает окно
        ctl.on_finish(2.0, 10)
        self.assertEqual(ctl.target, 3)
        # между 2 и 10 секундами окно не растёт и не падает
        ctl.on_finish(2.5, 10)
        self.assertEqual(ctl.target, 3)
        ctl.on_finish(10.0, 10)
        self.assertEqual(ctl.target, 3)
        # дольше 10 секунд — снижаем окно до 1
        ctl.on_finish(10.1, 10)
        self.assertEqual(ctl.target, 1)
        # ровно 50 МБ — ещё не большой файл, быстрое завершение поднимает окно
        ctl.on_finish(0.1, LARGE_FILE_BYTES)
        self.assertEqual(ctl.target, 2)
        # больше 50 МБ — окно 1
        ctl.on_finish(0.1, LARGE_FILE_BYTES + 1)
        self.assertEqual(ctl.target, 1)

        disabled = AdaptiveConcurrency(4, enabled=False)
        self.assertEqual(disabled.target, 4)
        disabled.on_finish(15.0, LARGE_FILE_BYTES * 2)
        disabled.on_large_file()
        disabled.on_slow_active()
        self.assertEqual(disabled.target, 4)

    def test_adaptive_ramps_to_max_for_fast_small_files(self):
        self.cfg.parallel_workers = 4
        self.cfg.adaptive_threads = True
        for i in range(12):
            self.write_local(f"fast{i}.txt", b"x")
        lock = threading.Lock()
        state = {"active": 0, "peak": 0}
        original_upload = self.remote.upload_file

        def tracking_upload(local_path: Path, remote_path: str) -> None:
            with lock:
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(0.05)
            try:
                original_upload(local_path, remote_path)
            finally:
                with lock:
                    state["active"] -= 1

        self.remote.upload_file = tracking_upload  # type: ignore[method-assign]
        counts = self.reconcile()
        self.assertEqual(counts["uploaded"], 12, counts)
        self.assertEqual(counts["errors"], 0, counts)
        self.assertEqual(state["peak"], 4, state)

    def test_adaptive_large_file_runs_alone(self):
        self.cfg.parallel_workers = 4
        self.cfg.adaptive_threads = True
        for i in range(4):
            self.write_local(f"small{i}.txt", b"s" * 10)
        self.write_local("big.bin", b"B" * 200)
        lock = threading.Lock()
        state = {"active": 0, "small_peak": 0, "big_active": []}
        original_upload = self.remote.upload_file

        def tracking_upload(local_path: Path, remote_path: str) -> None:
            with lock:
                state["active"] += 1
                if local_path.name == "big.bin":
                    state["big_active"].append(state["active"])
                else:
                    state["small_peak"] = max(state["small_peak"], state["active"])
            time.sleep(0.05)
            try:
                original_upload(local_path, remote_path)
            finally:
                with lock:
                    state["active"] -= 1

        self.remote.upload_file = tracking_upload  # type: ignore[method-assign]
        with patch("foldermirror.sync.LARGE_FILE_BYTES", 100):
            counts = self.reconcile()
        self.assertEqual(counts["uploaded"], 5, counts)
        self.assertEqual(counts["errors"], 0, counts)
        self.assertGreaterEqual(state["small_peak"], 2, state)
        self.assertEqual(state["big_active"], [1], state)

    def test_adaptive_parallel_cancel_stops_promptly(self):
        self.cfg.parallel_workers = 4
        self.cfg.adaptive_threads = True
        for i in range(6):
            self.write_local(f"cancel{i}.txt", b"x")
        cancel = threading.Event()
        self.remote.cancel_event = cancel  # type: ignore[attr-defined]

        def cancel_upload(local_path: Path, remote_path: str) -> None:
            cancel.set()
            raise SyncCancelled("Синхронизация остановлена")

        self.remote.upload_file = cancel_upload  # type: ignore[method-assign]
        with self.assertRaises(SyncCancelled):
            self.reconcile()

    def test_parallel_workers_setting_is_clamped(self):
        self.cfg.parallel_workers = 0
        self.assertEqual(self.engine.parallel_workers, 1)
        self.cfg.parallel_workers = 100
        self.assertEqual(self.engine.parallel_workers, 16)
        self.cfg.parallel_workers = "bad"  # type: ignore[assignment]
        self.assertEqual(self.engine.parallel_workers, 8)

    def test_adaptive_settings_default_and_roundtrip(self):
        cfg = Config()
        self.assertEqual(cfg.parallel_workers, 8)
        self.assertTrue(cfg.adaptive_threads)
        cfg.parallel_workers = 12
        cfg.adaptive_threads = False
        path = self.tmp / "config.json"
        save_config(cfg, path)
        loaded = load_config(path)
        self.assertEqual(loaded.parallel_workers, 12)
        self.assertFalse(loaded.adaptive_threads)

    def test_cancel_stops_reconcile_after_current_file(self):
        self.cfg.parallel_workers = 1
        self.write_local("a.txt", b"1")
        self.write_local("b.txt", b"2")
        calls: list[str] = []

        def cancel_upload(local_path, remote_path):
            calls.append(remote_path)
            raise SyncCancelled("Синхронизация остановлена")

        self.remote.upload_file = cancel_upload  # type: ignore[method-assign]
        with self.assertRaises(SyncCancelled):
            self.reconcile()
        self.assertEqual(len(calls), 1, "после отмены проход должен прерваться")

    def test_service_wires_cancel_event_to_client(self):
        service = FolderMirrorService(self.cfg, self.engine)
        self.assertIs(self.remote.cancel_event, service.stop_event)
        service.request_stop()
        self.assertTrue(service.stop_event.is_set())

    def test_integrity_check_logs_and_status_counts(self):
        self.write_local("same.txt", b"same")
        self.remote.put_remote(f"{self.base}/same.txt", b"same")
        with self.assertLogs("foldermirror.sync", level="INFO") as logs:
            counts = self.reconcile()
        self.assertEqual(counts["errors"], 0)
        self.assertEqual(counts["none"], 1)
        text = "\n".join(logs.output)
        self.assertIn("Проверка целостности: same.txt — MD5 совпадает", text)
        self.assertIn("Проверка целостности [", text)
        snap = self.engine.status.snapshot()
        self.assertEqual(snap.phase, "reconcile_done")
        self.assertEqual(snap.checked_md5, 1)
        self.assertEqual(snap.md5_mismatches, 0)

        # Повторный проход без изменений сверяет метаданные и пишет сводку.
        with self.assertLogs("foldermirror.sync", level="INFO") as logs2:
            counts2 = self.reconcile()
        self.assertEqual(counts2["none"], 1)
        text2 = "\n".join(logs2.output)
        self.assertIn("по метаданным 1, по MD5 0, расхождений 0", text2)
        self.assertEqual(self.engine.status.snapshot().checked_meta, 1)

    def test_download_md5_mismatch_is_reported_and_file_removed(self):
        self.remote.put_remote(f"{self.base}/bad.txt", b"good")

        def corrupt_download(remote_path: str, local_path: Path) -> None:
            local_path = Path(local_path)
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(b"BAD!")  # тот же размер, другой MD5

        self.remote.download_file = corrupt_download  # type: ignore[method-assign]
        with self.assertLogs("foldermirror.sync", level="INFO") as logs:
            counts = self.reconcile()
        self.assertEqual(counts["errors"], 1)
        self.assertFalse((self.local_root / "bad.txt").exists())
        text = "\n".join(logs.output)
        self.assertIn("MD5 скачанного файла НЕ совпадает", text)
        snap = self.engine.status.snapshot()
        self.assertEqual(snap.checked_md5, 1)
        self.assertEqual(snap.md5_mismatches, 1)

    def test_service_idle_status_explains_waiting_and_debounce(self):
        service = FolderMirrorService(self.cfg, self.engine)
        service._last_poll[0] = time.monotonic()
        service._watchdog_active = True
        service._idle_status(time.monotonic())
        wait_snap = service.status.snapshot()
        self.assertEqual(wait_snap.phase, "waiting")
        self.assertEqual(wait_snap.active_threads, 0)
        self.assertIn("следующий плановый опрос", wait_snap.reason)
        self.assertIn("watchdog включено", wait_snap.reason)

        service.notify_local_change(0)
        service._idle_status(time.monotonic())
        deb_snap = service.status.snapshot()
        self.assertEqual(deb_snap.phase, "debounce")
        self.assertIn("синхронизация начнётся через", deb_snap.reason)

    def test_conflict_rel_name(self):
        self.assertEqual(conflict_rel("dir/note.txt", datetime(2026, 5, 6, 7, 8, 9)),
                         "dir/note (конфликт 2026-05-06 07-08-09).txt")
        self.assertEqual(conflict_rel("archive.tar.gz", datetime(2026, 5, 6, 7, 8, 9)),
                         "archive.tar (конфликт 2026-05-06 07-08-09).gz")


if __name__ == "__main__":
    unittest.main()
