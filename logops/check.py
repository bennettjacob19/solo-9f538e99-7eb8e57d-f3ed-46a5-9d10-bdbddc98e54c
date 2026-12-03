"""Operator-triggered background integrity check (``PRAGMA quick_check``).

Why this exists
---------------
``quick_check`` scans the whole database.  It used to run inside
``LogStore.stats()``, i.e. on every dashboard load and every ``GET
/api/stats`` — exactly the requests an operator hammers during an incident.
The scan now runs only when the operator asks for it from the ops page, in a
background thread, and its conclusion is remembered per database file.

Decoupling from the slim cutover
--------------------------------
* The check uses its own read-only connection and never takes the
  reader/exclusive gate, so a cutover never waits for it, and log queries,
  appends and live stats keep flowing while a scan runs.
* ``LogStore.install_active()`` fires ``on_active_replaced`` hooks right
  after the atomic rename; this controller uses that hook to re-file any
  in-flight or completed result as belonging to the *old* file.
* A check still scanning when the file is replaced keeps reading the old
  inode through its open file descriptors (POSIX) and finishes with a
  conclusion that is explicitly *not* attributed to the new database
  ("随后完成").  Starting a new check cancels such a leftover run first
  ("中途取消"), so the operator can check the new database immediately.
* ``LogStore.checkpoint_and_close_writer()`` only waits a token 250 ms for
  the WAL to drain, so a long scan cannot stall the cutover either.

State
-----
``current``   latest completed conclusion for the *active* file.  Persisted
              to ``check-state.json`` (keyed by inode) so it survives
              restarts exactly as long as the file is not replaced.
``previous``  fate of the replaced file's check: ``running`` / ``completed``
              (``when``: ``before_swap`` | ``after_swap``) / ``cancelled`` /
              ``error``.  In-memory only; shown so old conclusions are never
              mistaken for the new database's.
"""
from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any

from .db import DbError, LogStore, connect

STATE_VERSION = 1


def file_identity(path: str) -> dict[str, Any] | None:
    """Inode-based identity of the active file.

    Survives checkpoints and appends (same inode); changes exactly when
    ``os.replace`` swaps the file, which is the only event that invalidates a
    check conclusion.
    """
    try:
        st = os.stat(path)
    except OSError:
        return None
    return {"ino": st.st_ino, "dev": st.st_dev, "size": st.st_size, "mtime_ns": st.st_mtime_ns}


def _same_file(a: dict[str, Any] | None, b: dict[str, Any] | None) -> bool:
    return bool(a and b) and a["ino"] == b["ino"] and a["dev"] == b["dev"]


class CheckController:
    """Single-flight background ``PRAGMA quick_check`` runner."""

    def __init__(self, store: LogStore, *, state_path: str | None = None, slow_ms: float = 0.0):
        self.store = store
        self.state_path = state_path or os.path.join(store.data_dir, "check-state.json")
        # Demo/test knob (LOGOPS_CHECK_SLOW_MS): sleep per SQLite progress
        # tick so "swap while a check is running" is observable.  0 in prod.
        self._slow_ms = max(0.0, float(slow_ms or 0.0))
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self._conn: sqlite3.Connection | None = None
        self._cancel_requested = False
        self._progress_every = 2000  # SQLite progress-handler tick (vm steps)
        self._run: dict[str, Any] | None = None
        self._current: dict[str, Any] | None = None
        self._previous: dict[str, Any] | None = None
        self._restore()
        store.on_active_replaced(self._on_active_replaced)

    # ---------------------------------------------------------- persistence
    def _restore(self) -> None:
        try:
            with open(self.state_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (FileNotFoundError, ValueError, OSError):
            return
        if data.get("version") != STATE_VERSION:
            return
        # The persisted conclusion is valid only if the active file was never
        # replaced since it was written.
        if _same_file(data.get("file"), file_identity(self.store.active_path)):
            self._current = data.get("conclusion")

    def _persist_locked(self) -> None:
        payload = {
            "version": STATE_VERSION,
            "file": file_identity(self.store.active_path),
            "conclusion": self._current,
            "updated_at": time.time(),
        }
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.state_path)

    def _delete_persisted(self) -> None:
        with contextlib.suppress(FileNotFoundError):
            os.remove(self.state_path)

    # -------------------------------------------------------------- control
    def start(self) -> dict[str, Any]:
        """Start a background check of the current active file.

        If a leftover check is still scanning the *previous* file (replaced
        by a slim cutover), it is cancelled first so the operator can check
        the new database immediately.
        """
        old_thread: threading.Thread | None = None
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                current_identity = file_identity(self.store.active_path)
                if self._run and _same_file(self._run.get("file"), current_identity):
                    raise DbError("完整性检查已在进行中")
                # The in-flight run targets the replaced file: cancel it.
                self._cancel_locked()
                old_thread = self._thread
        if old_thread is not None:
            # Join outside the lock: the winding-down scan needs the lock to
            # record its "cancelled" fate.
            old_thread.join(timeout=30)
            if old_thread.is_alive():
                raise DbError("旧检查尚未退出，请稍后再试")
        with self._lock:
            run = {
                "id": uuid.uuid4().hex[:12],
                "status": "running",
                "started_at": time.time(),
                "finished_at": None,
                "duration_seconds": None,
                "result": None,
                "detail": None,
                "error": None,
                "file": file_identity(self.store.active_path),
                "for_current_file": True,
            }
            self._cancel_requested = False
            self._run = run
            self._thread = threading.Thread(target=self._run_check, args=(run,), name="logops-check", daemon=True)
            self._thread.start()
        return self.status()

    def stop(self, timeout: float = 10.0) -> None:
        """Cancel any in-flight check and wait for the thread (tests/shutdown)."""
        with self._lock:
            thread = self._thread
            if thread is not None and thread.is_alive():
                self._cancel_locked()
        if thread is not None:
            thread.join(timeout=timeout)

    def _cancel_locked(self) -> None:
        self._cancel_requested = True
        conn = self._conn
        if conn is not None:
            with contextlib.suppress(sqlite3.Error):
                conn.interrupt()

    # ------------------------------------------------------------------ run
    def _pace(self) -> bool:
        """SQLite progress callback: return True to abort the statement."""
        if self._cancel_requested:
            return True
        if self._slow_ms:
            time.sleep(self._slow_ms / 1000.0)
        return False

    def _run_check(self, run: dict[str, Any]) -> None:
        conn: sqlite3.Connection | None = None
        try:
            conn = connect(self.store.active_path, readonly=True)
            with self._lock:
                self._conn = conn
                if self._cancel_requested:  # cancelled before the scan began
                    conn.interrupt()
            conn.set_progress_handler(lambda: 1 if self._pace() else 0, self._progress_every)
            rows = conn.execute("PRAGMA quick_check").fetchall()
            problems = [str(row[0]) for row in rows if str(row[0]) != "ok"]
            if problems:
                self._finish(run, status="failed", result="failed", detail="; ".join(problems[:5]))
            else:
                self._finish(run, status="ok", result="ok")
        except sqlite3.OperationalError as exc:
            if "interrupted" in str(exc).lower():
                self._finish(run, status="cancelled")
            else:
                self._finish(run, status="error", error=f"{type(exc).__name__}: {exc}")
        except sqlite3.Error as exc:  # noqa: BLE001 - recorded for the operator
            self._finish(run, status="error", error=f"{type(exc).__name__}: {exc}")
        finally:
            with self._lock:
                self._conn = None
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.close()

    def _finish(
        self,
        run: dict[str, Any],
        *,
        status: str,
        result: str | None = None,
        detail: str | None = None,
        error: str | None = None,
    ) -> None:
        with self._lock:
            finished = time.time()
            run.update(
                status=status,
                result=result,
                detail=detail,
                error=error,
                finished_at=finished,
                duration_seconds=round(finished - float(run["started_at"]), 3),
            )
            run["for_current_file"] = _same_file(run.get("file"), file_identity(self.store.active_path))
            if run["for_current_file"]:
                if status in ("ok", "failed"):
                    self._current = {
                        "result": result,
                        "detail": detail,
                        "started_at": run["started_at"],
                        "finished_at": finished,
                        "duration_seconds": run["duration_seconds"],
                    }
                    with contextlib.suppress(OSError):
                        self._persist_locked()
                # cancelled/error on the current file: keep the older conclusion.
            else:
                # The file was replaced mid-scan: this outcome describes the
                # old database and must never count toward the new one.
                self._previous = {
                    "outcome": "cancelled" if status == "cancelled" else "completed" if status in ("ok", "failed") else "error",
                    "when": "after_swap",
                    "result": result,
                    "detail": detail,
                    "error": error,
                    "started_at": run["started_at"],
                    "finished_at": finished,
                    "duration_seconds": run["duration_seconds"],
                }

    # ---------------------------------------------------------- replace hook
    def _on_active_replaced(self) -> None:
        """Called by the store right after the atomic rename of a slim swap."""
        with self._lock:
            run = self._run
            if run is not None and run.get("status") == "running" and run.get("for_current_file"):
                # In-flight scan now describes the old inode; its final fate
                # (completed / cancelled) is recorded by _finish().
                run["for_current_file"] = False
                self._previous = {
                    "outcome": "running",
                    "when": "after_swap",
                    "result": None,
                    "detail": None,
                    "error": None,
                    "started_at": run["started_at"],
                    "finished_at": None,
                    "duration_seconds": None,
                }
            elif self._current is not None:
                # The remembered conclusion described the file just replaced.
                self._previous = {
                    "outcome": "completed",
                    "when": "before_swap",
                    "result": self._current.get("result"),
                    "detail": self._current.get("detail"),
                    "error": None,
                    "started_at": self._current.get("started_at"),
                    "finished_at": self._current.get("finished_at"),
                    "duration_seconds": self._current.get("duration_seconds"),
                }
            else:
                self._previous = None
            self._current = None
            with contextlib.suppress(OSError):
                self._delete_persisted()

    # --------------------------------------------------------------- status
    def status(self) -> dict[str, Any]:
        with self._lock:
            run = json.loads(json.dumps(self._run)) if self._run else None
            current = json.loads(json.dumps(self._current)) if self._current else None
            previous = json.loads(json.dumps(self._previous)) if self._previous else None
            running = self._thread is not None and self._thread.is_alive()
        if run is not None and run.get("file"):
            run["for_current_file"] = _same_file(run["file"], file_identity(self.store.active_path))
        return {"running": running, "run": run, "current": current, "previous": previous}
