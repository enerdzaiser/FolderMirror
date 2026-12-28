"""Тесты потокобезопасного статуса и его отображения в GUI."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from foldermirror.status import (
    COLOR_ERROR,
    COLOR_OK,
    COLOR_WARN,
    COLOR_WORK,
    StatusSnapshot,
    SyncStatus,
    build_status_view,
)


class SyncStatusTests(unittest.TestCase):
    def test_counters_and_snapshot(self):
        status = SyncStatus(max_threads=8, adaptive=True)
        status.update(
            phase="syncing", activity="Синхронизация файлов",
            folder="E:/Docs", files_total=10,
        )
        status.task_started()
        status.task_started()
        status.op_started("upload")
        status.op_started("upload")
        status.op_started("download")
        status.op_started("delete")
        status.file_done()
        status.add_integrity(meta=2, md5=1)
        snap = status.snapshot()
        self.assertEqual(snap.phase, "syncing")
        self.assertEqual(snap.active_threads, 2)
        self.assertEqual(snap.active_uploads, 2)
        self.assertEqual(snap.active_downloads, 1)
        self.assertEqual(snap.active_deletes, 1)
        self.assertEqual(snap.files_done, 1)
        self.assertEqual(snap.files_total, 10)
        self.assertEqual(snap.checked_meta, 2)
        self.assertEqual(snap.checked_md5, 1)

        status.task_finished()
        status.task_finished()
        status.task_finished()  # не должно уходить в минус
        status.op_finished("upload")
        status.op_finished("upload")
        status.op_finished("upload")
        snap = status.snapshot()
        self.assertEqual(snap.active_threads, 0)
        self.assertEqual(snap.active_uploads, 0)

    def test_unknown_field_rejected(self):
        status = SyncStatus()
        with self.assertRaises(KeyError):
            status.update(unknown_field=1)


class StatusViewTests(unittest.TestCase):
    def test_idle_waiting_explains_reason_and_threads(self):
        snap = StatusSnapshot(
            phase="waiting", activity="Ожидание изменений",
            reason="следующий плановый опрос через 12 с; наблюдение watchdog включено",
            active_threads=0, target_threads=0, max_threads=8, adaptive=True,
            checked_meta=5, checked_md5=2,
        )
        view = build_status_view(True, snap)
        self.assertEqual(view.color, COLOR_OK)
        self.assertIn("Синхронизация работает", view.header)
        self.assertIn("используется 0 из 8", view.detail)
        self.assertIn("адаптивный режим", view.detail)
        self.assertIn("Проверка целостности: по метаданным 5, по MD5 2", view.detail)
        self.assertIn("Почему сейчас нет операций: следующий плановый опрос через 12 с", view.detail)

    def test_active_sync_shows_progress_ops_and_retry_reason(self):
        snap = StatusSnapshot(
            phase="syncing", activity="Проверка целостности и сверка файлов",
            reason="HTTP 429 от API, повтор через 2.0 с",
            folder="E:/Docs", active_threads=3, target_threads=4,
            max_threads=8, adaptive=True, active_uploads=2,
            active_downloads=1, active_deletes=0, files_done=5,
            files_total=10, checked_meta=7, checked_md5=3, md5_mismatches=1,
        )
        view = build_status_view(True, snap)
        self.assertEqual(view.color, COLOR_WORK)
        self.assertIn("используется 3 из 8", view.detail)
        self.assertIn("текущее окно 4", view.detail)
        self.assertIn("файлов 5 из 10", view.detail)
        self.assertIn("сейчас: загрузок 2, скачиваний 1", view.detail)
        self.assertIn("Папка: E:/Docs", view.detail)
        self.assertIn("по MD5 3, расхождений 1", view.detail)
        self.assertIn("Причина паузы: HTTP 429 от API, повтор через 2.0 с", view.detail)

    def test_fixed_mode_and_no_operations_during_scan(self):
        snap = StatusSnapshot(
            phase="scanning_local", activity="Сканирую локальные файлы",
            active_threads=0, target_threads=0, max_threads=4, adaptive=False,
        )
        view = build_status_view(True, snap)
        self.assertIn("используется 0 из 4", view.detail)
        self.assertIn("фиксированный режим", view.detail)
        self.assertNotIn("адаптивный", view.detail)
        self.assertIn("Почему сейчас нет операций", view.detail)

    def test_error_and_stopped_states(self):
        snap = StatusSnapshot(
            phase="error", activity="Ошибка синхронизации",
            reason="E:/Docs: нет доступа", active_threads=0,
            max_threads=8, adaptive=True,
        )
        view = build_status_view(False, snap)
        self.assertEqual(view.color, COLOR_ERROR)
        self.assertIn("Ошибка синхронизации", view.header)
        self.assertIn("Почему сейчас нет операций: E:/Docs: нет доступа", view.detail)

        stopped = build_status_view(False, None, stopped_by_user=True)
        self.assertEqual(stopped.color, COLOR_WARN)
        self.assertIn("не запущена", stopped.header)
        self.assertIn("остановлена пользователем", stopped.detail)

        fresh = build_status_view(False, None)
        self.assertIn("чтобы начать", fresh.detail)

    def test_stopping_state(self):
        view = build_status_view(
            True, StatusSnapshot(phase="stopping", activity="Остановка синхронизации",
                                 reason="остановка по запросу пользователя"),
            stopping=True,
        )
        self.assertEqual(view.color, COLOR_WARN)
        self.assertIn("Останавливаю", view.header)
        self.assertIn("остановка по запросу пользователя", view.detail)


if __name__ == "__main__":
    unittest.main()
