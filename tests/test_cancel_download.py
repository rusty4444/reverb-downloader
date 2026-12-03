"""Tests for cancelling a download in progress (Reverb 0.5.5).

Covers:
- Cancel during a real HTTP download against a local test HTTP server
- Cancel during M4B conversion with a real ffmpeg child (including silent child termination)
- Cancel of a queued row with no worker yet and a torrent waiting-lane waiter
- Cancel racing final promotion (cancel-wins-fully with backup restore, and done-wins-fully with 409)
- 404 for unknown id; 409 for done/failed/cancelled rows
- Retry after cancel starts cleanly from scratch; DELETE on cancelled row removes row only
- Boot recovery (init_db + resume_pending_downloads) skips cancelled rows
- Partial workspace removed and library untouched
- Client alias (/api/client/downloads/<id>/cancel) + app key auth + capabilities.cancel_download
- Worker raising an exception after cancel never overwrites cancelled with failed/done
- TorBox torrent forgotten on cancel
- Web UI JS syntax + Cancel / Cancelled / Retry / Remove flows in Node
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

from test_resumable_downloads import app, _IsolatedEnvMixin


class _CancelHTTPMixin(_IsolatedEnvMixin):
    def setUp(self):
        super().setUp()
        self.server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3.0)
        super().tearDown()

    def _req(self, path, method="GET", body=None, headers=None):
        hdrs = dict(headers or {})
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        req = urllib.request.Request(self.base + path, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8")), dict(resp.headers)
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            return e.code, parsed, dict(e.headers)


class CancelDownloadTests(_CancelHTTPMixin, unittest.TestCase):
    def _make_mp3(self, path, duration=1.0):
        subprocess.run(
            [
                "ffmpeg", "-v", "error", "-y",
                "-f", "lavfi", "-i", "anullsrc=r=22050:cl=mono",
                "-t", str(duration), "-c:a", "libmp3lame", "-b:a", "64k",
                str(path),
            ],
            check=True,
        )

    def _assert_cancelled_row(self, row):
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["detail"], "Cancelled")
        self.assertEqual(row["progress_pct"], 0)
        self.assertEqual(row["path"], "")
        self.assertEqual(row["error"], "")
        self.assertEqual(row["error_code"], "")
        self.assertEqual(row["error_hint"], "")
        self.assertEqual(row["error_diagnostic"], "")

    def test_capabilities_and_client_alias_with_app_key(self):
        st, info, _ = self._req("/api/info")
        self.assertEqual(st, 200)
        self.assertEqual(info["capabilities"], {"progressive_search": True, "cancel_download": True})

        key = app.create_access_key("Yarn")["key"]
        st_cli, cli_info, _ = self._req("/api/client/info", headers={"Authorization": f"Bearer {key}"})
        self.assertEqual(st_cli, 200)
        self.assertEqual(cli_info["capabilities"], {"progressive_search": True, "cancel_download": True})

        dl_id = app.create_download({
            "source": "librivox", "source_id": "lv-key-1", "title": "Key Cancel",
            "author": "Test Author", "format": "mp3",
        })
        st_unauth, _, _ = self._req(f"/api/client/downloads/{dl_id}/cancel", method="POST")
        self.assertEqual(st_unauth, 401)

        st_ok, body, _ = self._req(
            f"/api/client/downloads/{dl_id}/cancel",
            method="POST",
            headers={"Authorization": f"Bearer {key}"},
        )
        self.assertEqual(st_ok, 200)
        self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})
        self._assert_cancelled_row(app.get_download(dl_id))

    def test_404_and_409_status_codes(self):
        st404, body404, _ = self._req("/api/downloads/deadbeef1234/cancel", method="POST")
        self.assertEqual(st404, 404)
        self.assertEqual(body404, {"error": "Not found"})

        for terminal in ("done", "failed", "cancelled"):
            with self.subTest(status=terminal):
                dl_id = app.create_download({
                    "source": "librivox", "source_id": f"lv-{terminal}", "title": f"Book {terminal}",
                    "author": "Test Author", "format": "mp3",
                })
                app.update_download(dl_id, status=terminal, detail=terminal)
                st409, body409, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
                self.assertEqual(st409, 409)
                self.assertEqual(body409, {"error": "Only a queued or running download can be cancelled"})
                self.assertEqual(app.get_download(dl_id)["status"], terminal)

    def test_cancel_queued_row_without_worker_and_boot_skips_cancelled(self):
        dl_id = app.create_download({
            "source": "librivox", "source_id": "lv-q1", "title": "Queued Only",
            "author": "Test Author", "format": "mp3",
        })
        ws = app._dl_workspace(dl_id)
        ws.mkdir(parents=True, exist_ok=True)
        (ws / "000.mp3.part").write_bytes(b"stale partial")
        app.update_download(
            dl_id,
            progress_pct=35,
            error="prior error",
            error_code="network",
            error_hint="retry later",
            error_diagnostic="diag",
            torbox_id="9876",
        )

        forgotten = []
        with patch.object(app, "torbox_forget", side_effect=lambda rec: forgotten.append(rec.get("torbox_id"))):
            st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
            # Wait briefly for background torbox_forget thread
            deadline = time.monotonic() + 2.0
            while not forgotten and time.monotonic() < deadline:
                time.sleep(0.02)

        self.assertEqual(st, 200)
        self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})
        self.assertEqual(forgotten, ["9876"])
        self._assert_cancelled_row(app.get_download(dl_id))
        self.assertFalse(ws.exists())
        self.assertEqual(list(self.lib_dir.rglob("*")), [])

        # Queue runner (non-retry) and boot recovery must skip cancelled rows.
        self.assertFalse(app.enqueue_download(dl_id))
        recoverable = app.init_db()
        self.assertNotIn(dl_id, recoverable)
        resumed = app.resume_pending_downloads()
        self.assertNotIn(dl_id, resumed)
        self.assertEqual(app.get_download(dl_id)["status"], "cancelled")

    def test_cancel_torrent_waiting_lane_waiter(self):
        first = app.create_download({
            "source": "magnet", "source_id": "m1", "title": "First Torrent",
            "author": "Author", "format": "mp3",
            "audio_url": "magnet:?xt=urn:btih:" + "1" * 40,
        })
        second = app.create_download({
            "source": "magnet", "source_id": "m2", "title": "Second Torrent",
            "author": "Author", "format": "mp3",
            "audio_url": "magnet:?xt=urn:btih:" + "2" * 40,
        })
        entered = threading.Event()
        release = threading.Event()
        waiting = threading.Event()
        calls = []
        orig_update = app.update_download

        def spy_update(job, **fields):
            orig_update(job, **fields)
            if job == second and fields.get("detail", "").startswith("Waiting for torrent slot"):
                waiting.set()

        def fake_once(d, *args, **kwargs):
            calls.append(d["id"])
            entered.set()
            release.wait(10)

        def fake_torrent(d):
            app._aria2_download(d, d["audio_url"], app._dl_workspace(d["id"]) / "bt")

        first_ctrl = None
        with patch.object(app, "update_download", side_effect=spy_update), \
             patch.object(app, "_download_torrent", side_effect=fake_torrent), \
             patch.object(app, "_aria2_download_once", side_effect=fake_once):
            try:
                self.assertTrue(app.enqueue_download(first))
                self.assertTrue(entered.wait(5))
                with app._dl_lock:
                    first_ctrl = app._dl_active[first]
                self.assertTrue(app.enqueue_download(second))
                self.assertTrue(waiting.wait(5))
                st, body, _ = self._req(f"/api/downloads/{second}/cancel", method="POST")
                self.assertEqual(st, 200)
                self.assertEqual(body, {"cancelled": second, "status": "cancelled"})
                self._assert_cancelled_row(app.get_download(second))
                self.assertEqual(calls, [first])
                self.assertEqual(app._torrent_lane_queue, [])
                self.assertFalse(app._dl_workspace(second).exists())
            finally:
                release.set()
                if first_ctrl is not None:
                    self.assertTrue(first_ctrl.done_event.wait(10))
        self.assertIsNone(app._torrent_lane_owner)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "ffmpeg/ffprobe required")
    def test_cancel_during_real_http_download_then_retry_and_delete(self):
        fixture_mp3 = self.root / "chapter.mp3"
        self._make_mp3(fixture_mp3, duration=0.4)
        real_bytes = fixture_mp3.read_bytes()

        first_chunk_sent = threading.Event()
        release_stall = threading.Event()
        request_count = [0]

        class SlowAudioHandler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                request_count[0] += 1
                attempt = request_count[0]
                if attempt == 1:
                    # Send partial bytes then stall so cancel interrupts a real live HTTP stream.
                    total = len(real_bytes) * 4
                    self.send_response(200)
                    self.send_header("Content-Type", "audio/mpeg")
                    self.send_header("Content-Length", str(total))
                    self.end_headers()
                    try:
                        self.wfile.write(real_bytes[:1024])
                        self.wfile.flush()
                        first_chunk_sent.set()
                        release_stall.wait(10)
                    except OSError:
                        pass
                else:
                    # On retry, serve the full valid MP3 cleanly.
                    self.send_response(200)
                    self.send_header("Content-Type", "audio/mpeg")
                    self.send_header("Content-Length", str(len(real_bytes)))
                    self.end_headers()
                    self.wfile.write(real_bytes)

        http_srv = ThreadingHTTPServer(("127.0.0.1", 0), SlowAudioHandler)
        http_thread = threading.Thread(target=http_srv.serve_forever, daemon=True)
        http_thread.start()
        audio_url = f"http://127.0.0.1:{http_srv.server_port}/ch0.mp3"

        try:
            dl_id = app.create_download({
                "source": "librivox",
                "source_id": "lv-http-cancel",
                "title": "HTTP Cancel Book",
                "author": "Jane Tester",
                "format": "mp3",
            })
            lv_book = {
                "source": "librivox",
                "source_id": "lv-http-cancel",
                "title": "HTTP Cancel Book",
                "author": "Jane Tester",
                "chapter_urls": [audio_url],
            }
            ws = app._dl_workspace(dl_id)

            with patch.object(app, "get_librivox_book", return_value=lv_book):
                self.assertTrue(app.enqueue_download(dl_id))
                self.assertTrue(first_chunk_sent.wait(5), "HTTP download did not start")
                # Wait briefly until partial file exists in workspace
                deadline = time.monotonic() + 3.0
                while not (ws / "000.mp3.part").exists() and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue((ws / "000.mp3.part").exists())

                t0 = time.monotonic()
                st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
                elapsed = time.monotonic() - t0
                self.assertEqual(st, 200)
                self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})
                # Must unblock promptly (not wait 60s for socket timeout)
                self.assertLess(elapsed, 4.0)
                self._assert_cancelled_row(app.get_download(dl_id))
                self.assertFalse(ws.exists())
                self.assertEqual(list(self.lib_dir.rglob("*")), [])
                with app._dl_lock:
                    self.assertNotIn(dl_id, app._dl_active)

                # Retry after cancel starts fresh and completes.
                st_r, body_r, _ = self._req(f"/api/downloads/{dl_id}/retry", method="POST")
                self.assertEqual(st_r, 200)
                self.assertEqual(body_r["id"], dl_id)
                self.assertFalse(body_r["already_active"])

                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    row = app.get_download(dl_id)
                    if row and row["status"] in ("done", "failed"):
                        break
                    time.sleep(0.05)
                row = app.get_download(dl_id)
                self.assertEqual(row["status"], "done", row)
                self.assertTrue(Path(row["path"]).is_file())
                self.assertFalse(ws.exists())

                # Also verify DELETE on a cancelled row removes row only and leaves unrelated library files intact.
                unrelated = self.lib_dir / "Other Author" / "Keep Book" / "Keep.mp3"
                unrelated.parent.mkdir(parents=True, exist_ok=True)
                unrelated.write_bytes(b"keep me")
                c_id = app.create_download({
                    "source": "librivox", "source_id": "lv-del-c", "title": "To Remove",
                    "author": "Other Author", "format": "mp3",
                })
                st_c, _, _ = self._req(f"/api/downloads/{c_id}/cancel", method="POST")
                self.assertEqual(st_c, 200)
                st_d, body_d, _ = self._req(f"/api/downloads/{c_id}", method="DELETE")
                self.assertEqual(st_d, 200)
                self.assertEqual(body_d, {"deleted": c_id})
                self.assertIsNone(app.get_download(c_id))
                self.assertTrue(unrelated.is_file())
        finally:
            release_stall.set()
            http_srv.shutdown()
            http_srv.server_close()
            http_thread.join(timeout=3.0)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "ffmpeg/ffprobe required")
    def test_cancel_during_conversion_terminates_real_ffmpeg_and_silent_child(self):
        # 1) Real ffmpeg child converting a long synthetic audio file into M4B
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "conv-real-ffmpeg",
            "title": "Long Convert",
            "author": "Conv Author",
            "audio_url": "magnet:?xt=urn:btih:" + "b" * 40,
            "format": "m4b",
        })
        ws = app._dl_workspace(dl_id)
        payload = ws / "bt"
        payload.mkdir(parents=True)
        long_mp3 = payload / "book.mp3"
        # 30s MP3 takes enough real ffmpeg work (or we slow it with a silent real ffmpeg child)
        self._make_mp3(long_mp3, duration=2.0)
        app._update_dl_state(ws, transfer_complete=True, payload_dir="bt")

        ffmpeg_started = threading.Event()
        spawned_procs = []
        orig_popen = subprocess.Popen

        def spy_popen(cmd, *args, **kwargs):
            # Replace the real ffmpeg encode command with a real silent ffmpeg child
            # (anullsrc with -re throttled so it stays running silently with real ffmpeg binary).
            if cmd and Path(cmd[0]).name == "ffmpeg" and "-progress" in cmd:
                real_silent_cmd = [
                    "ffmpeg", "-hide_banner", "-loglevel", "quiet",
                    "-re", "-f", "lavfi", "-i", "anullsrc=r=22050:cl=mono",
                    "-t", "60", "-f", "null", "-",
                ]
                proc = orig_popen(real_silent_cmd, *args, **kwargs)
                spawned_procs.append(proc)
                ffmpeg_started.set()
                return proc
            return orig_popen(cmd, *args, **kwargs)

        with patch.object(app.subprocess, "Popen", side_effect=spy_popen), \
             patch.object(app, "_detect_chapters", return_value=[]):
            self.assertTrue(app.enqueue_download(dl_id))
            self.assertTrue(ffmpeg_started.wait(10), "ffmpeg conversion did not start")
            # Confirm row transitioned to converting
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if app.get_download(dl_id)["status"] == "converting":
                    break
                time.sleep(0.02)
            self.assertEqual(app.get_download(dl_id)["status"], "converting")
            self.assertTrue(spawned_procs)
            self.assertIsNone(spawned_procs[0].poll())

            st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
            self.assertEqual(st, 200)
            self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})

        # Silent real ffmpeg child must be terminated/reaped, workspace gone, library empty, no fallback!
        self.assertEqual(len(spawned_procs), 1, "Cancel must never fall back to a second encoder")
        self.assertIsNotNone(spawned_procs[0].poll())
        self._assert_cancelled_row(app.get_download(dl_id))
        self.assertFalse(ws.exists())
        self.assertEqual(list(self.lib_dir.rglob("*")), [])
        with app._dl_lock:
            self.assertNotIn(dl_id, app._dl_active)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "ffmpeg/ffprobe required")
    def test_cancel_during_detect_chapters_does_not_fall_through_to_convert(self):
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "conv-detect-cancel",
            "title": "Detect Cancel",
            "author": "Conv Author",
            "audio_url": "magnet:?xt=urn:btih:" + "c" * 40,
            "format": "m4b",
        })
        ws = app._dl_workspace(dl_id)
        payload = ws / "bt"
        payload.mkdir(parents=True)
        self._make_mp3(payload / "book.mp3", duration=0.5)
        app._update_dl_state(ws, transfer_complete=True, payload_dir="bt")

        started = threading.Event()
        orig_popen = subprocess.Popen
        convert_called = []

        def spy_popen(cmd, *args, **kwargs):
            if cmd and Path(cmd[0]).name == "ffmpeg" and "-af" in cmd:
                real_silent = [
                    "ffmpeg", "-hide_banner", "-loglevel", "quiet",
                    "-re", "-f", "lavfi", "-i", "anullsrc=r=22050:cl=mono",
                    "-t", "60", "-f", "null", "-",
                ]
                proc = orig_popen(real_silent, *args, **kwargs)
                started.set()
                return proc
            return orig_popen(cmd, *args, **kwargs)

        with patch.object(app.subprocess, "Popen", side_effect=spy_popen), \
             patch.object(app, "_convert_to_m4b", side_effect=lambda *a, **kw: convert_called.append(True)):
            self.assertTrue(app.enqueue_download(dl_id))
            self.assertTrue(started.wait(10))
            st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
            self.assertEqual(st, 200)
            self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})

        self.assertEqual(convert_called, [], "_detect_chapters must re-throw _DownloadCancelled")
        self._assert_cancelled_row(app.get_download(dl_id))
        self.assertFalse(ws.exists())

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "ffmpeg/ffprobe required")
    def test_cancel_racing_promotion_wins_fully_and_restores_backup(self):
        fixture = self.root / "fixture.m4b"
        subprocess.run(
            ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=22050:cl=mono", "-t", "0.1", "-c:a", "aac", str(fixture)],
            check=True,
        )
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "race-win",
            "title": "Race Win",
            "author": "Race Author",
            "audio_url": "magnet:?xt=urn:btih:" + "d" * 40,
            "format": "mp3",
        })
        ws = app._dl_workspace(dl_id)
        payload = ws / "bt"
        payload.mkdir(parents=True)
        shutil.copy2(fixture, payload / "book.m4b")
        app._update_dl_state(ws, transfer_complete=True, payload_dir="bt")

        # Pre-existing library file at the exact destination must be restored if cancel wins the race.
        dest = self.lib_dir / "Race Author" / "Race Win" / "Race Win.m4b"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"preexisting-book-bytes")

        entered, release, cancelling, cancelled_done = (threading.Event() for _ in range(4))
        orig_replace = os.replace
        result = {}

        def held_replace(src, dst):
            if str(self.lib_dir) in str(dst):
                entered.set()
                if not release.wait(10):
                    raise AssertionError("promotion barrier not released")
            return orig_replace(src, dst)

        def do_cancel():
            cancelling.set()
            st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
            result["status"] = st
            result["body"] = body
            cancelled_done.set()

        with patch.object(app.os, "replace", side_effect=held_replace):
            app.enqueue_download(dl_id)
            self.assertTrue(entered.wait(10))
            with app._dl_lock:
                ctrl = app._dl_active[dl_id]
            t = threading.Thread(target=do_cancel)
            t.start()
            try:
                self.assertTrue(cancelling.wait(5))
                time.sleep(0.05)
                # Cancel must serialize on ctrl._lock until os.replace releases it.
                self.assertFalse(cancelled_done.is_set())
            finally:
                release.set()
                self.assertTrue(cancelled_done.wait(10))
                self.assertTrue(ctrl.done_event.wait(10))
                t.join(timeout=5)

        self.assertEqual(result["status"], 200)
        self.assertEqual(result["body"], {"cancelled": dl_id, "status": "cancelled"})
        self._assert_cancelled_row(app.get_download(dl_id))
        self.assertEqual(dest.read_bytes(), b"preexisting-book-bytes")
        self.assertFalse(ws.exists())

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "ffmpeg/ffprobe required")
    def test_cancel_after_done_transition_returns_409_and_keeps_library_intact(self):
        fixture = self.root / "fixture2.m4b"
        subprocess.run(
            ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=22050:cl=mono", "-t", "0.1", "-c:a", "aac", str(fixture)],
            check=True,
        )
        dl_id = app.create_download({
            "source": "magnet",
            "source_id": "race-lose",
            "title": "Race Lose",
            "author": "Race Author",
            "audio_url": "magnet:?xt=urn:btih:" + "e" * 40,
            "format": "mp3",
        })
        ws = app._dl_workspace(dl_id)
        payload = ws / "bt"
        payload.mkdir(parents=True)
        shutil.copy2(fixture, payload / "book.m4b")
        app._update_dl_state(ws, transfer_complete=True, payload_dir="bt")

        # Hold worker AFTER _complete_download has committed status='done' (inside _cleanup_workspace)
        # so the worker is still in _dl_active when cancel arrives.
        done_committed = threading.Event()
        release_cleanup = threading.Event()
        orig_cleanup = app._cleanup_workspace

        def held_cleanup(rid):
            if rid == dl_id:
                done_committed.set()
                release_cleanup.wait(10)
            return orig_cleanup(rid)

        with patch.object(app, "_cleanup_workspace", side_effect=held_cleanup):
            app.enqueue_download(dl_id)
            self.assertTrue(done_committed.wait(10))
            with app._dl_lock:
                ctrl = app._dl_active.get(dl_id)
            try:
                st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
                self.assertEqual(st, 409)
                self.assertEqual(body, {"error": "Only a queued or running download can be cancelled"})
            finally:
                release_cleanup.set()
                if ctrl is not None:
                    self.assertTrue(ctrl.done_event.wait(10))

        row = app.get_download(dl_id)
        self.assertEqual(row["status"], "done")
        self.assertTrue(Path(row["path"]).is_file())

    def test_worker_raising_after_cancel_never_overwrites_cancelled_with_failed(self):
        dl_id = app.create_download({
            "source": "librivox",
            "source_id": "lv-raise-after-cancel",
            "title": "Raise After Cancel",
            "author": "Test Author",
            "format": "mp3",
        })
        entered = threading.Event()
        cancelled_called = threading.Event()

        def bad_worker(d):
            entered.set()
            cancelled_called.wait(5)
            # Even if the worker tries to call update_download and then raises a generic error:
            app.update_download(d["id"], status="failed", detail="should not stick", progress_pct=88)
            raise RuntimeError("boom after cancel")

        with patch.object(app, "_download_librivox", side_effect=bad_worker):
            self.assertTrue(app.enqueue_download(dl_id))
            self.assertTrue(entered.wait(5))
            with app._dl_lock:
                ctrl = app._dl_active[dl_id]

            def trigger():
                time.sleep(0.05)
                cancelled_called.set()

            threading.Thread(target=trigger, daemon=True).start()
            st, body, _ = self._req(f"/api/downloads/{dl_id}/cancel", method="POST")
            self.assertTrue(ctrl.done_event.wait(5))

        self.assertEqual(st, 200)
        self.assertEqual(body, {"cancelled": dl_id, "status": "cancelled"})
        self._assert_cancelled_row(app.get_download(dl_id))

    def test_web_ui_js_syntax_and_cancel_controls_in_node(self):
        if shutil.which("node") is None:
            self.skipTest("node not installed")
        m = re.search(r"<script>(.*?)</script>", app.HTML, re.S)
        self.assertIsNotNone(m)
        page_js = m.group(1)

        # 1. Pure syntax check with `node --check`
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as f:
            f.write(page_js)
            js_path = f.name
        try:
            chk = subprocess.run(["node", "--check", js_path], capture_output=True, text=True, timeout=10)
            self.assertEqual(chk.returncode, 0, f"node --check failed:\n{chk.stderr}")
        finally:
            Path(js_path).unlink(missing_ok=True)

        # 2. Functional DOM test of Cancel button, Cancelled badge, Retry + Remove buttons
        harness = f"""
const assert = require('assert');
let downloadsData = [
  {{ id: 'dl111111', title: 'Active Book', author: 'A1', status: 'downloading', detail: 'Downloading 40%', progress_pct: 40, size_bytes: 0, created_at: '2026-01-01 00:00:00' }},
  {{ id: 'dl222222', title: 'Queued Book', author: 'A2', status: 'queued', detail: 'Waiting for torrent slot · queue position 1', progress_pct: 0, size_bytes: 0, created_at: '2026-01-01 00:00:00' }},
  {{ id: 'dl333333', title: 'Cancelled Book', author: 'A3', status: 'cancelled', detail: 'Cancelled', progress_pct: 0, size_bytes: 0, created_at: '2026-01-01 00:00:00' }},
  {{ id: 'dl444444', title: 'Done Book', author: 'A4', status: 'done', detail: 'Done', progress_pct: 100, size_bytes: 1234, path: '/lib/a.m4b', format: 'm4b', created_at: '2026-01-01 00:00:00' }},
];
const calls = [];
const confirms = [];
const buttonsByAttr = {{}};

function parseButtons(html) {{
  for (const k of Object.keys(buttonsByAttr)) delete buttonsByAttr[k];
  const re = /<button[^>]*?(data-(?:cancel|retry|del))="([^"]+)"([^>]*)>([^<]*)<\\/button>/g;
  let match;
  while ((match = re.exec(html)) !== null) {{
    const attr = match[1];
    const id = match[2];
    const rest = match[3];
    const modeMatch = /data-del-mode="([^"]+)"/.exec(rest);
    const dataset = {{}};
    if (attr === 'data-cancel') dataset.cancel = id;
    if (attr === 'data-retry') dataset.retry = id;
    if (attr === 'data-del') dataset.del = id;
    if (modeMatch) dataset.delMode = modeMatch[1];
    const btn = {{ dataset, text: match[4], disabled: false, onclick: null }};
    if (!buttonsByAttr[attr]) buttonsByAttr[attr] = [];
    buttonsByAttr[attr].push(btn);
  }}
}}

const dlListEl = {{
  _html: '',
  get innerHTML() {{ return this._html; }},
  set innerHTML(v) {{ this._html = v; parseButtons(v); }},
}};
const appEl = {{ innerHTML: '' }};
const toastEl = {{ textContent: '', classList: {{ add() {{}}, remove() {{}} }} }};

global.window = {{ addEventListener() {{}}, location: {{ hash: '#/downloads', reload() {{}} }} }};
global.location = global.window.location;
global.localStorage = {{ getItem() {{ return ''; }}, setItem() {{}}, removeItem() {{}} }};
const noopEl = {{ innerHTML: '', textContent: '', value: '', classList: {{ add() {{}}, remove() {{}}, toggle() {{}} }}, addEventListener() {{}}, querySelector() {{ return null; }}, style: {{}} }};
global.document = {{
  cookie: '',
  querySelector(sel) {{
    if (sel === '#dlList') return dlListEl;
    if (sel === '#app') return appEl;
    if (sel === '#toast') return toastEl;
    return noopEl;
  }},
  querySelectorAll(sel) {{
    const m = /^\\[(data-(?:cancel|retry|del))\\]$/.exec(sel);
    if (m) return buttonsByAttr[m[1]] || [];
    return [];
  }},
  getElementById() {{ return noopEl; }},
  addEventListener() {{}},
}};
global.confirm = (msg) => {{ confirms.push(msg); return true; }};
global.setInterval = () => 0;
global.setTimeout = () => 0;
global.clearTimeout = () => {{}};
global.fetch = async (url, opts) => {{
  calls.push({{ url, method: (opts && opts.method) || 'GET' }});
  if (url === '/api/downloads') {{
    return {{ ok: true, status: 200, json: async () => ({{ downloads: downloadsData }}), text: async () => '' }};
  }}
  if (url === '/api/downloads/dl111111/cancel') {{
    downloadsData = downloadsData.map(d => d.id === 'dl111111' ? {{ ...d, status: 'cancelled', detail: 'Cancelled', progress_pct: 0 }} : d);
    return {{ ok: true, status: 200, json: async () => ({{ cancelled: 'dl111111', status: 'cancelled' }}), text: async () => '' }};
  }}
  if (url === '/api/downloads/dl333333/retry') {{
    downloadsData = downloadsData.map(d => d.id === 'dl333333' ? {{ ...d, status: 'queued', detail: 'Queued' }} : d);
    return {{ ok: true, status: 200, json: async () => ({{ id: 'dl333333', status: 'queued' }}), text: async () => '' }};
  }}
  if (url === '/api/downloads/dl111111' && opts && opts.method === 'DELETE') {{
    downloadsData = downloadsData.filter(d => d.id !== 'dl111111');
    return {{ ok: true, status: 200, json: async () => ({{ deleted: 'dl111111' }}), text: async () => '' }};
  }}
  return {{ ok: true, status: 200, json: async () => ({{}}), text: async () => '' }};
}};

{page_js}

(async () => {{
  state.downloads = downloadsData;
  lastListFingerprint = null;
  renderDownloadsList();

  // Active rows (downloading + queued) have Cancel button; done & cancelled do not.
  assert.deepStrictEqual((buttonsByAttr['data-cancel'] || []).map(b => b.dataset.cancel), ['dl111111', 'dl222222']);
  // Cancelled row has Retry + Remove buttons and "Cancelled" label.
  assert.deepStrictEqual((buttonsByAttr['data-retry'] || []).map(b => b.dataset.retry), ['dl333333']);
  const delCancelled = (buttonsByAttr['data-del'] || []).find(b => b.dataset.del === 'dl333333');
  assert.strictEqual(delCancelled.text, 'Remove');
  assert.ok(dlListEl.innerHTML.includes('<span class="badge cancelled">Cancelled</span>'));

  // Clicking Cancel confirms exact message and calls POST /api/downloads/<id>/cancel
  await buttonsByAttr['data-cancel'][0].onclick();
  assert.strictEqual(confirms[0], 'Cancel this download? Partial files are discarded.');
  assert.ok(calls.some(c => c.url === '/api/downloads/dl111111/cancel' && c.method === 'POST'));
  // After refresh, dl111111 now shows Retry + Remove and no Cancel
  assert.deepStrictEqual((buttonsByAttr['data-cancel'] || []).map(b => b.dataset.cancel), ['dl222222']);
  assert.ok((buttonsByAttr['data-retry'] || []).some(b => b.dataset.retry === 'dl111111'));

  // Clicking Retry on cancelled row dl333333 calls POST /api/downloads/dl333333/retry
  const retryBtn = (buttonsByAttr['data-retry'] || []).find(b => b.dataset.retry === 'dl333333');
  await retryBtn.onclick();
  assert.ok(calls.some(c => c.url === '/api/downloads/dl333333/retry' && c.method === 'POST'));
  // Clicking Remove on cancelled row dl111111 calls DELETE /api/downloads/dl111111
  const remBtn = (buttonsByAttr['data-del'] || []).find(b => b.dataset.del === 'dl111111');
  assert.strictEqual(remBtn.text, 'Remove');
  await remBtn.onclick();
  assert.ok(calls.some(c => c.url === '/api/downloads/dl111111' && c.method === 'DELETE'));
  console.log('WEB_UI_CANCEL_OK');
}})().catch(err => {{ console.error(err); process.exit(1); }});
"""
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as f:
            f.write(harness)
            harness_path = f.name
        try:
            proc = subprocess.run(["node", harness_path], capture_output=True, text=True, timeout=15)
            self.assertEqual(proc.returncode, 0, f"Node UI test failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}")
            self.assertIn("WEB_UI_CANCEL_OK", proc.stdout)
        finally:
            Path(harness_path).unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main()
