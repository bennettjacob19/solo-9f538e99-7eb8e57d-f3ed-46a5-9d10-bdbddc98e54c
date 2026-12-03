"""Background quick_check controller tests.

Run:  python3 -m unittest discover -s tests -v

Covers the operational promises of the on-demand integrity check:

* ``stats()`` / ``GET /api/stats`` no longer scan the database;
* a check runs in the background while queries, appends and stats continue;
* a slim cutover completes even while a check is mid-scan, and the old
  file's result is filed as "随后完成" or "中途取消" — never counted toward
  the new database;
* a failed replacement keeps the old conclusion;
* the conclusion survives a restart exactly as long as the file is not
  replaced.
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logops.check import CheckController  # noqa: E402
from logops.db import DbError, LogRecord, LogStore  # noqa: E402
from logops.slim import SlimController  # noqa: E402
from logops.web import create_app  # noqa: E402


def wait_for(fn, timeout: float = 30.0, interval: float = 0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition not met in time")


def wait_idle(ctl: SlimController, timeout: float = 30.0) -> dict:
    return wait_for(lambda: None if ctl.busy() else ctl.status(), timeout)


def make_free_pages(store: LogStore, keep: int) -> None:
    import sqlite3

    conn = sqlite3.connect(store.active_path)
    try:
        conn.execute("DELETE FROM logs WHERE id <= (SELECT max(id) FROM logs) - ?", (keep,))
        conn.commit()
    finally:
        conn.close()


class GatedCheck(CheckController):
    """Test double: holds the first scan inside the progress callback until
    the gate is released (or the run is cancelled), so tests can swap the
    database while a check is deterministically still scanning."""

    def __init__(self, *args, gate: threading.Event, entered: threading.Event, **kwargs):
        self._gate = gate
        self._entered = entered
        self._released_first = False
        super().__init__(*args, **kwargs)
        # Tick often so even small test databases hit the gate mid-scan.
        self._progress_every = 50

    def _pace(self) -> bool:
        if not self._released_first:
            self._entered.set()
            while not self._gate.is_set():
                if self._cancel_requested:
                    self._released_first = True
                    return True
                time.sleep(0.01)
            self._released_first = True
        return super()._pace()


class StoreStatsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()

    def tearDown(self) -> None:
        self.store.stop()
        self.tmp.cleanup()

    def test_stats_does_not_run_quick_check(self) -> None:
        self.store.append([LogRecord(f"s-{i}", "INFO", "x" * 300) for i in range(200)])
        stats = self.store.stats()
        # The inline integrity scan is gone from the hot path; the on-demand
        # result lives in CheckController instead.
        self.assertNotIn("integrity", stats)
        self.assertEqual(stats["count"], 200)


class CheckLifecycleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()
        self.store.append([LogRecord(f"c-{i}", "INFO", "y" * 300) for i in range(300)])
        self.ctl = CheckController(self.store)

    def tearDown(self) -> None:
        self.ctl.stop()
        self.store.stop()
        self.tmp.cleanup()

    def test_check_completes_and_survives_restart_while_file_unreplaced(self) -> None:
        self.ctl.start()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["run"]["status"], "ok", status)
        self.assertEqual(status["current"]["result"], "ok")
        self.assertIsNotNone(status["current"]["finished_at"])
        self.assertTrue(status["run"]["for_current_file"])

        # New process view, same file: the conclusion is restored.
        ctl2 = CheckController(self.store)
        restored = ctl2.status()
        self.assertEqual(restored["current"]["result"], "ok")
        self.assertEqual(restored["current"]["finished_at"], status["current"]["finished_at"])

    def test_double_start_conflicts(self) -> None:
        gate, entered = threading.Event(), threading.Event()
        ctl = GatedCheck(self.store, gate=gate, entered=entered)
        ctl.start()
        self.assertTrue(entered.wait(10))
        with self.assertRaises(DbError):
            ctl.start()
        gate.set()
        wait_for(lambda: not ctl.status()["running"])
        ctl.stop()

    def test_check_reports_corruption(self) -> None:
        self.store.checkpoint_wal()
        # Corrupt the b-tree header of a middle page of the main file.
        with open(self.store.active_path, "r+b") as fh:
            fh.seek(4096 * 2)
            fh.write(b"\xff" * 16)
            fh.flush()
            os.fsync(fh.fileno())
        self.ctl.start()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["current"]["result"], "failed", status)
        self.assertTrue(status["current"]["detail"])

    def test_startup_still_validates_active_db(self) -> None:
        self.store.stop()
        with open(self.store.active_path, "r+b") as fh:
            fh.seek(4096 * 2)
            fh.write(b"\xff" * 16)
            fh.flush()
            os.fsync(fh.fileno())
        with self.assertRaises(DbError):
            LogStore(self.tmp.name)
        # Reopen a working store for tearDown.
        os.remove(self.store.active_path)
        self.store = LogStore(self.tmp.name)
        self.store.start()


class SwapInteractionTest(unittest.TestCase):
    """The headline scenario: a slow check straddles the slim cutover."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()
        self.store.append([LogRecord(f"seed-{i}", "INFO", "y" * 300) for i in range(1500)])
        make_free_pages(self.store, keep=300)
        self.gate = threading.Event()
        self.entered = threading.Event()
        self.ctl = GatedCheck(self.store, gate=self.gate, entered=self.entered)

    def tearDown(self) -> None:
        self.gate.set()
        self.ctl.stop()
        self.store.stop()
        self.tmp.cleanup()

    def _finish_slim(self) -> dict:
        slim = SlimController(self.store)
        slim.start()
        status = wait_idle(slim)
        self.assertEqual(status["phase"], "done", status)
        return status

    def test_swap_completes_while_check_running_old_result_not_counted(self) -> None:
        self.ctl.start()
        self.assertTrue(self.entered.wait(10), "check never started scanning")

        # Service continues while the scan is parked mid-check.
        self.store.append([LogRecord("during-check", "WARN", "written mid-scan")])
        self.assertTrue(self.store.query(request_id="during-check"))
        self.assertEqual(self.store.stats()["count"], 301)

        # The cutover must not wait for the scan.
        t0 = time.monotonic()
        self._finish_slim()
        self.assertLess(time.monotonic() - t0, 20)
        self.assertTrue(self.ctl.status()["running"], "check should still be scanning the old file")

        # Let the scan finish on the old inode: "随后完成", filed under the old
        # file, and NOT counted toward the new database.
        self.gate.set()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["run"]["status"], "ok", status)
        self.assertFalse(status["run"]["for_current_file"])
        self.assertIsNone(status["current"], "old result must not count toward the new db")
        self.assertEqual(status["previous"]["outcome"], "completed")
        self.assertEqual(status["previous"]["when"], "after_swap")
        self.assertEqual(status["previous"]["result"], "ok")

        # The operator can immediately check the new database.
        self.ctl.start()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["current"]["result"], "ok", status)
        self.assertTrue(status["run"]["for_current_file"])

    def test_starting_new_check_cancels_leftover_old_file_scan(self) -> None:
        self.ctl.start()
        self.assertTrue(self.entered.wait(10))
        self._finish_slim()
        self.assertTrue(self.ctl.status()["running"])

        # Operator clicks "立即检查新库": the old-file scan is cancelled and a
        # fresh check of the new database runs instead.
        self.ctl.start()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["previous"]["outcome"], "cancelled", status)
        self.assertEqual(status["current"]["result"], "ok")
        self.assertTrue(status["run"]["for_current_file"])

    def test_failed_replacement_keeps_old_conclusion(self) -> None:
        self.gate.set()  # ungated: let the first check complete normally
        self.ctl.start()
        status = wait_for(lambda: None if self.ctl.status()["running"] else self.ctl.status())
        self.assertEqual(status["current"]["result"], "ok")

        # The swap never happens (injected failure before the rename), so the
        # active file is untouched and the conclusion must be kept.
        slim = SlimController(self.store)

        def boom(point: str) -> None:
            if point == "before_swap":
                raise RuntimeError("injected failure")

        slim.fault_hook = boom
        slim.start()
        self.assertEqual(wait_idle(slim)["phase"], "failed")

        status = self.ctl.status()
        self.assertEqual(status["current"]["result"], "ok", "conclusion lost although file was not replaced")
        self.assertIsNone(status["previous"])
        # ... including across a restart.
        ctl2 = CheckController(self.store)
        self.assertEqual(ctl2.status()["current"]["result"], "ok")

    def test_successful_swap_clears_conclusion_but_reports_old_fate(self) -> None:
        self.gate.set()
        self.ctl.start()
        wait_for(lambda: not self.ctl.status()["running"])
        self.assertEqual(self.ctl.status()["current"]["result"], "ok")

        self._finish_slim()
        status = self.ctl.status()
        self.assertIsNone(status["current"], "old conclusion must not count toward the new db")
        self.assertEqual(status["previous"]["outcome"], "completed")
        self.assertEqual(status["previous"]["when"], "before_swap")
        self.assertEqual(status["previous"]["result"], "ok")


class WebCheckTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LogStore(self.tmp.name)
        self.store.start()
        self.store.append([LogRecord(f"w-{i}", "INFO", "z" * 200) for i in range(500)])
        self.slim = SlimController(self.store)
        self.check = CheckController(self.store)
        self.app = create_app(self.store, self.slim, self.check)
        self.client = self.app.test_client()

    def tearDown(self) -> None:
        self.check.stop()
        self.store.stop()
        self.tmp.cleanup()

    def test_stats_payload_carries_check_status_but_no_scan(self) -> None:
        payload = self.client.get("/api/stats").get_json()
        self.assertIn("check", payload)
        self.assertFalse(payload["check"]["running"])
        self.assertNotIn("integrity", payload["stats"])

    def test_check_endpoints_and_index_page(self) -> None:
        resp = self.client.post("/api/check")
        self.assertEqual(resp.status_code, 202)
        status = wait_for(lambda: (lambda p: p if not p["running"] else None)(self.client.get("/api/check").get_json()))
        self.assertEqual(status["current"]["result"], "ok")
        self.assertIsNotNone(status["current"]["finished_at"])
        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn("quick_check", page.get_data(as_text=True))

    def test_conflict_while_running_then_immediate_recheck_after_swap(self) -> None:
        gate, entered = threading.Event(), threading.Event()
        gated = GatedCheck(self.store, gate=gate, entered=entered)
        app = create_app(self.store, self.slim, gated)
        client = app.test_client()
        try:
            self.assertEqual(client.post("/api/check").status_code, 202)
            self.assertTrue(entered.wait(10))
            # Same file still being scanned: conflict.
            self.assertEqual(client.post("/api/check").status_code, 409)
            # Reads/writes/stats keep flowing during the scan.
            self.assertEqual(client.post("/api/logs", json={"records": [{"request_id": "mid-scan", "message": "hi"}]}).status_code, 200)
            self.assertEqual(client.get("/api/logs?request_id=mid-scan").get_json()["count"], 1)
            self.assertEqual(client.get("/api/stats").status_code, 200)
        finally:
            gate.set()
            gated.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
