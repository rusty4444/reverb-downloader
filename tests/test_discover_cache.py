"""Comprehensive offline tests for Reverb's durable daily Discover cache.

Covers:
- Cold non-blocking GET + async build with deliberately slow upstream (real HTTP timing)
- Warm GET performs zero upstream catalogue/ABS fetches
- Fake-clock 24h daily staleness, stale-while-refresh, and due refresh scheduler
- Coalesced concurrent refresh=1 (singleflight) and failure backoff / no retry storms
- Partial and total upstream failures preserving last-good shelves + sanitized last_error
- Cold failure never falsely marked valid empty state (updated_at remains null)
- Atomic persistence across simulated restarts, corrupt cache recovery, bounded retention
- Persisted Discover book records resolving /api/book and POST /api/client/downloads after restart
- Settings/source/ABS identity scoping, live owned-book hiding, owned=show, and non-destructive invalidation
- Auth gating & /api/client/discover alias
"""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

spec = importlib.util.spec_from_file_location("reverb", Path(__file__).resolve().parents[1] / "app.py")
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


def _book(source, sid, title, author="Frank Herbert", **extra):
    base = {
        "source": source,
        "source_id": sid,
        "title": title,
        "author": author,
        "narrator": "",
        "duration_sec": 3600,
        "duration_estimated": False,
        "cover_url": "",
        "audio_url": f"https://example.invalid/{sid}.mp3" if source == "fullaudiobooks" else "",
        "chapter_urls": [f"https://example.invalid/{sid}-01.mp3"] if source == "goldenaudiobooks" else [],
        "language": "English",
        "category": "",
        "description": "A classic science fiction audiobook adventure in the desert.",
        "stat": "1K downloads",
    }
    base.update(extra)
    return base


class _HTTPDiscoverMixin:
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="reverb-disc-test-")
        self.root = Path(self._td.name)
        self.cfg_dir = self.root / "config"
        self.lib_dir = self.root / "library"
        self.cfg_dir.mkdir(parents=True, exist_ok=True)
        self.lib_dir.mkdir(parents=True, exist_ok=True)
        self._patches = [
            patch.object(app, "CONFIG_DIR", self.cfg_dir),
            patch.object(app, "DB_PATH", self.cfg_dir / "reverb.db"),
            patch.object(app, "COVERS_DIR", self.cfg_dir / "covers"),
            patch.object(app, "TEMP_DIR", self.cfg_dir / "temp"),
            patch.object(app, "DEFAULT_LIBRARY", str(self.lib_dir)),
            patch.object(app, "_abs_scan_and_match", return_value=None),
        ]
        for p in self._patches:
            p.start()
        app.init_db()
        app._discover_reset_state(clear_disk=True)
        app.owned_invalidate(mark_discover=False)
        self.server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        app.discover_wait_inflight(timeout=5.0)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3.0)
        app._discover_reset_state(clear_disk=False)
        for p in reversed(self._patches):
            p.stop()
        self._td.cleanup()

    def _req(self, path, method="GET", body=None, headers=None):
        hdrs = dict(headers or {})
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        req = urllib.request.Request(self.base + path, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            return e.code, parsed


class DiscoverCacheTests(_HTTPDiscoverMixin, unittest.TestCase):
    def test_real_http_slow_upstream_cold_nonblocking_and_warm_no_upstream(self):
        release = threading.Event()
        calls = []

        def slow_librivox(shelf="popular", genre="", limit=20, refresh=False):
            calls.append((shelf, genre, limit, refresh))
            release.wait(timeout=5.0)
            return [_book("librivox", f"lv-{shelf}-1", f"Dune {shelf}"), _book("librivox", "bad-1", "Dune DVDRip")]

        with patch.object(app, "discover_librivox", side_effect=slow_librivox):
            t0 = time.monotonic()
            st, cold = self._req("/api/discover?view=overview&source=all")
            dt_cold = time.monotonic() - t0
            self.assertEqual(st, 200)
            self.assertLess(dt_cold, 0.5, f"Cold GET blocked for {dt_cold:.3f}s")
            self.assertEqual(cold["shelves"], [])
            self.assertIsNone(cold["cache"]["updated_at"])
            self.assertTrue(cold["cache"]["refreshing"])
            self.assertTrue(cold["cache"]["stale"])
            self.assertIsNone(cold["cache"]["last_error"])

            release.set()
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

        # Warm GET must not call upstream catalogues or ABS at all
        def fail_if_called(*a, **kw):
            raise AssertionError("Warm GET must never call upstream!")

        with patch.object(app, "discover_librivox", side_effect=fail_if_called), \
             patch.object(app, "owned_index", side_effect=fail_if_called):
            t1 = time.monotonic()
            st2, warm = self._req("/api/discover?view=overview&source=all")
            dt_warm = time.monotonic() - t1
            self.assertEqual(st2, 200)
            self.assertLess(dt_warm, 0.2)
            self.assertGreaterEqual(len(warm["shelves"]), 1)
            titles = [b["title"] for sh in warm["shelves"] for b in sh["books"]]
            self.assertNotIn("Dune DVDRip", titles)
            self.assertIsInstance(warm["cache"]["updated_at"], (int, float))
            self.assertFalse(warm["cache"]["refreshing"])
            self.assertFalse(warm["cache"]["stale"])
            self.assertIsNone(warm["cache"]["last_error"])

            # Client alias with key also serves warm without upstream
            st_unauth, _ = self._req("/api/client/discover?view=overview&source=all")
            self.assertEqual(st_unauth, 401)
            key = app.create_access_key("Yarn")["key"]
            st_cli, cli_warm = self._req(
                "/api/client/discover?view=overview&source=all",
                headers={"Authorization": f"Bearer {key}"},
            )
            self.assertEqual(st_cli, 200)
            self.assertEqual(len(cli_warm["shelves"]), len(warm["shelves"]))
            self.assertEqual(cli_warm["cache"]["updated_at"], warm["cache"]["updated_at"])

    def test_fake_clock_daily_24h_stale_while_refresh_and_scheduler(self):
        clock = [1700000000.0]
        gen = [1]

        def fake_lv(shelf="popular", genre="", limit=20, refresh=False):
            return [_book("librivox", f"lv-{gen[0]}-{shelf}", f"Book Gen {gen[0]} {shelf}")]

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_librivox", side_effect=fake_lv):
            # Initial cold build
            st, cold = self._req("/api/discover?view=overview")
            self.assertEqual(st, 200)
            self.assertTrue(cold["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

            st, v1 = self._req("/api/discover?view=overview")
            self.assertEqual(st, 200)
            ts1 = v1["cache"]["updated_at"]
            self.assertEqual(ts1, 1700000000.0)
            self.assertFalse(v1["cache"]["stale"])
            self.assertIn("Book Gen 1", v1["shelves"][0]["books"][0]["title"])

            # Also observe a secondary variant
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

            # Advance 23h 59m 59s -> still fresh, no rebuild
            clock[0] += 86399.0
            st, still_fresh = self._req("/api/discover?view=overview")
            self.assertEqual(st, 200)
            self.assertFalse(still_fresh["cache"]["stale"])
            self.assertFalse(still_fresh["cache"]["refreshing"])
            self.assertEqual(still_fresh["cache"]["updated_at"], ts1)

            # Advance +2s -> past 24h! Stale-while-refresh returns old shelves immediately & schedules rebuild
            clock[0] += 2.0
            gen[0] = 2
            gate = threading.Event()
            orig_lv = fake_lv

            def gated_lv(*a, **kw):
                gate.wait(timeout=5.0)
                return orig_lv(*a, **kw)

            with patch.object(app, "discover_librivox", side_effect=gated_lv):
                st, stale_resp = self._req("/api/discover?view=overview")
                self.assertEqual(st, 200)
                self.assertTrue(stale_resp["cache"]["stale"])
                self.assertTrue(stale_resp["cache"]["refreshing"])
                # Last-good shelves returned immediately without blanking
                self.assertIn("Book Gen 1", stale_resp["shelves"][0]["books"][0]["title"])
                gate.set()
                self.assertTrue(app.discover_wait_inflight(timeout=5.0))

            st, v2 = self._req("/api/discover?view=overview")
            self.assertEqual(st, 200)
            self.assertFalse(v2["cache"]["stale"])
            self.assertFalse(v2["cache"]["refreshing"])
            self.assertGreater(v2["cache"]["updated_at"], ts1)
            self.assertIn("Book Gen 2", v2["shelves"][0]["books"][0]["title"])

            # Advance another 24h and verify daily scheduler refreshes default + observed variants
            clock[0] += 86400.0
            gen[0] = 3
            scheduled = app.discover_run_due_refreshes(include_default=True)
            self.assertGreaterEqual(len(scheduled), 2)
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st, v3 = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st, 200)
            self.assertIn("Book Gen 3", v3["shelves"][0]["books"][0]["title"])
            self.assertFalse(v3["cache"]["stale"])

    def test_singleflight_coalesced_manual_refresh_and_backoff_prevents_retry_storms(self):
        clock = [1700001000.0]
        call_count = [0]
        release = threading.Event()

        def lv_ok(shelf="popular", genre="", limit=20, refresh=False):
            if shelf == "popular":
                call_count[0] += 1
                release.wait(timeout=5.0)
            return [_book("librivox", f"lv-{call_count[0]}-{shelf}", f"Title {call_count[0]}")]

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_librivox", side_effect=lv_ok):
            release.set()
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(call_count[0], 1)

            # Fire 5 concurrent refresh=1 requests -> coalesced into 1 upstream call
            release.clear()
            responses = []
            def worker():
                responses.append(self._req("/api/discover?view=popular&source=librivox&refresh=1"))

            threads = [threading.Thread(target=worker) for _ in range(5)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5.0)
            for st, body in responses:
                self.assertEqual(st, 200)
                self.assertTrue(body["cache"]["refreshing"])
                # Never blank last good shelves during refresh
                self.assertEqual(len(body["shelves"]), 2)
            release.set()
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(call_count[0], 2)

        # Cold failure backoff: no request-driven retry storm, but explicit refresh=1 bypasses backoff
        fail_calls = [0]

        def lv_fail(*a, **kw):
            fail_calls[0] += 1
            raise RuntimeError("GET https://archive.org/secret?token=abc123 failed at /data/config/reverb.db Bearer rvb_secret")

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_librivox", side_effect=lv_fail):
            st, r1 = self._req("/api/discover?view=new&source=librivox")
            self.assertEqual(st, 200)
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            first_fail_calls = fail_calls[0]
            self.assertGreater(first_fail_calls, 0)

            # Subsequent normal GETs within backoff window must NOT trigger retries
            st, r2 = self._req("/api/discover?view=new&source=librivox")
            self.assertEqual(st, 200)
            self.assertIsNone(r2["cache"]["updated_at"])
            self.assertTrue(r2["cache"]["stale"])
            self.assertFalse(r2["cache"]["refreshing"])
            self.assertIsNotNone(r2["cache"]["last_error"])
            # Verify strict sanitization
            err = r2["cache"]["last_error"]
            for leaked in ("https://", "archive.org", "token=", "abc123", "/data/config", "rvb_secret", "Bearer"):
                self.assertNotIn(leaked, err)
            self.assertEqual(fail_calls[0], first_fail_calls)

            # Manual refresh=1 bypasses backoff
            st, r3 = self._req("/api/discover?view=new&source=librivox&refresh=1")
            self.assertEqual(st, 200)
            self.assertTrue(r3["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertGreater(fail_calls[0], first_fail_calls)

    def test_partial_and_total_failure_preserve_last_good_shelves(self):
        app.set_settings({"sources": {"fullaudiobooks": True, "librivox": True, "goldenaudiobooks": False}})
        clock = [1700002000.0]

        def full_v1(shelf="popular", genre="", limit=20, refresh=False):
            return [_book("fullaudiobooks", f"fb-v1-{shelf}", f"Full V1 {shelf}")]

        def lv_v1(shelf="popular", genre="", limit=20, refresh=False):
            return [_book("librivox", f"lv-v1-{shelf}", f"LV V1 {shelf}")]

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_fullaudiobooks", side_effect=full_v1), \
             patch.object(app, "discover_librivox", side_effect=lv_v1):
            self._req("/api/discover?view=new&source=all")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st, warm = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st, 200)
            self.assertEqual([sh["source"] for sh in warm["shelves"]], ["fullaudiobooks", "librivox"])
            ts1 = warm["cache"]["updated_at"]

        # Partial failure: fullaudiobooks fails with sensitive details, librivox succeeds with V2
        clock[0] += 10.0

        def full_fail(*a, **kw):
            raise RuntimeError("Upstream https://fullaudiobooks.com/api?api_key=XYZ /Users/sam/app.py crashed")

        def lv_v2(shelf="popular", genre="", limit=20, refresh=False):
            return [_book("librivox", f"lv-v2-{shelf}", f"LV V2 {shelf}")]

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_fullaudiobooks", side_effect=full_fail), \
             patch.object(app, "discover_librivox", side_effect=lv_v2):
            self._req("/api/discover?view=new&source=all&refresh=1")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st, partial = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st, 200)
            # Provider order and last-good fullaudiobooks shelf preserved!
            self.assertEqual([sh["source"] for sh in partial["shelves"]], ["fullaudiobooks", "librivox"])
            self.assertEqual(partial["shelves"][0]["books"][0]["title"], "Full V1 new")
            self.assertEqual(partial["shelves"][1]["books"][0]["title"], "LV V2 new")
            self.assertIn("fullaudiobooks", partial["errors"])
            self.assertIsNotNone(partial["cache"]["last_error"])
            self.assertNotIn("https://", partial["cache"]["last_error"])
            self.assertNotIn("XYZ", partial["cache"]["last_error"])
            self.assertNotIn("/Users/sam", partial["cache"]["last_error"])
            ts2 = partial["cache"]["updated_at"]
            self.assertGreater(ts2, ts1)

        # Total failure: both providers fail -> keep last-good shelves and unchanged updated_at
        clock[0] += 10.0
        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_fullaudiobooks", side_effect=full_fail), \
             patch.object(app, "discover_librivox", side_effect=RuntimeError("Archive down")):
            self._req("/api/discover?view=new&source=all&refresh=1")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st, kept = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st, 200)
            self.assertEqual(len(kept["shelves"]), 2)
            self.assertEqual(kept["shelves"][0]["books"][0]["title"], "Full V1 new")
            self.assertEqual(kept["shelves"][1]["books"][0]["title"], "LV V2 new")
            self.assertEqual(kept["cache"]["updated_at"], ts2)
            self.assertIsNotNone(kept["cache"]["last_error"])

    def test_restart_persistence_book_resolution_corrupt_recovery_and_bounded_retention(self):
        lv_book = _book("librivox", "pride_prejudice_lv", "Pride and Prejudice", author="Jane Austen")

        with patch.object(app, "discover_librivox", return_value=[lv_book]):
            self._req("/api/discover?view=overview&source=all")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

        # Verify files persisted on disk
        snaps = list((self.cfg_dir / "discover_cache" / "snapshots").glob("*.json"))
        self.assertEqual(len(snaps), 1)
        self.assertTrue((self.cfg_dir / "discover_cache" / "records.json").exists())

        # Simulate complete process restart (wipe all in-memory caches)
        app._discover_reset_state(clear_disk=False)

        def fail_upstream(*a, **kw):
            raise RuntimeError("Upstream offline after restart")

        # Warm GET serves from disk with zero upstream calls
        with patch.object(app, "discover_librivox", side_effect=fail_upstream):
            st, after_restart = self._req("/api/discover?view=overview&source=all")
            self.assertEqual(st, 200)
            self.assertEqual(after_restart["shelves"][0]["books"][0]["source_id"], "pride_prejudice_lv")
            self.assertFalse(after_restart["cache"]["refreshing"])
            self.assertFalse(after_restart["cache"]["stale"])

        # Persisted discover record still resolves /api/book and POST /api/client/downloads after restart
        key = app.create_access_key("Phone")["key"]
        with patch.object(app, "get_librivox_book", side_effect=fail_upstream), \
             patch.object(app, "enqueue_download") as enq:
            st_b, book_detail = self._req("/api/book?source=librivox&id=pride_prejudice_lv")
            self.assertEqual(st_b, 200)
            self.assertEqual(book_detail["title"], "Pride and Prejudice")
            self.assertEqual(book_detail["author"], "Jane Austen")

            st_dl, dl_resp = self._req(
                "/api/client/downloads",
                method="POST",
                body={"source": "librivox", "source_id": "pride_prejudice_lv"},
                headers={"Authorization": f"Bearer {key}"},
            )
            self.assertEqual(st_dl, 200)
            self.assertEqual(dl_resp["status"], "queued")
            enq.assert_called_once()

        # Corrupt cache recovery: corrupt snapshot file and records.json
        snaps[0].write_text("{corrupt truncated json", encoding="utf-8")
        (self.cfg_dir / "discover_cache" / "records.json").write_text("NOT JSON", encoding="utf-8")
        app._discover_reset_state(clear_disk=False)

        with patch.object(app, "discover_librivox", return_value=[lv_book]):
            st_c, recovered = self._req("/api/discover?view=overview&source=all")
            self.assertEqual(st_c, 200)
            self.assertTrue(recovered["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st_ok, rebuilt = self._req("/api/discover?view=overview&source=all")
            self.assertEqual(st_ok, 200)
            self.assertEqual(rebuilt["shelves"][0]["books"][0]["source_id"], "pride_prejudice_lv")

        # Bounded retention: cap snapshots and records
        with patch.object(app, "DISCOVER_MAX_SNAPSHOTS", 2), \
             patch.object(app, "DISCOVER_MAX_RECORDS", 3):
            for idx, genre in enumerate(("Fantasy", "Mystery", "Horror", "History")):
                with patch.object(app, "discover_librivox", return_value=[
                    _book("librivox", f"g-{idx}-1", f"Genre Book {idx} A"),
                    _book("librivox", f"g-{idx}-2", f"Genre Book {idx} B"),
                ]):
                    self._req(f"/api/discover?view=genre&source=librivox&genre={genre}")
                    self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            on_disk = list((self.cfg_dir / "discover_cache" / "snapshots").glob("*.json"))
            self.assertLessEqual(len(on_disk), 2)
            rec_data = json.loads((self.cfg_dir / "discover_cache" / "records.json").read_text(encoding="utf-8"))
            self.assertLessEqual(len(rec_data["records"]), 3)

    def test_settings_source_abs_scopes_and_live_owned_hiding(self):
        books = [
            _book("librivox", "b1", "Dune", author="Frank Herbert"),
            _book("librivox", "b2", "Foundation", author="Isaac Asimov"),
            _book("librivox", "b3", "Hyperion", author="Dan Simmons"),
        ]
        owned_titles = {"dune"}

        def fake_abs_req(cfg, method, path, payload=None, timeout=30):
            return {
                "results": [
                    {"media": {"metadata": {"title": "Dune", "authorName": "Frank Herbert", "seriesName": ""}}}
                    if "dune" in owned_titles else
                    {"media": {"metadata": {"title": "Foundation", "authorName": "Isaac Asimov", "seriesName": ""}}}
                ]
            }

        app.set_settings({
            "sources": {"librivox": True, "fullaudiobooks": False, "goldenaudiobooks": False},
            "audiobookshelf": {"enabled": True, "url": "http://abs-a.local", "apiKey": "tok-a", "libraryId": "lib-1"},
        })
        with patch.object(app, "discover_librivox", return_value=books), \
             patch.object(app, "_abs_request", side_effect=fake_abs_req):
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

        # Warm GET hides Dune without calling upstream; owned=show shows Dune flagged in_library
        with patch.object(app, "discover_librivox", side_effect=AssertionError("no upstream")), \
             patch.object(app, "_abs_request", side_effect=AssertionError("no upstream ABS")):
            st, hid = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st, 200)
            self.assertTrue(hid["owned_checked"])
            self.assertGreaterEqual(hid["owned_hidden"], 1)
            self.assertNotIn("Dune", [b["title"] for b in hid["shelves"][0]["books"]])

            st2, shown = self._req("/api/discover?view=popular&source=librivox&owned=show")
            self.assertEqual(st2, 200)
            by_title = {b["title"]: b for b in shown["shelves"][0]["books"]}
            self.assertTrue(by_title["Dune"]["in_library"])
            self.assertFalse(by_title["Foundation"]["in_library"])

            # Unrelated setting change (format -> mp3) must NOT invalidate healthy Discover cache
            st_set, _ = self._req("/api/settings", method="POST", body={"format": "mp3"})
            self.assertEqual(st_set, 200)
            st3, still_warm = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st3, 200)
            self.assertFalse(still_warm["cache"]["stale"])
            self.assertFalse(still_warm["cache"]["refreshing"])

        # Library change -> owned_invalidate keeps healthy shelves while scheduling owned refresh
        owned_titles.clear()
        owned_titles.add("foundation")
        app.owned_invalidate()

        with patch.object(app, "discover_librivox", side_effect=AssertionError("owned-only refresh should not refetch catalogues")), \
             patch.object(app, "_abs_request", side_effect=fake_abs_req):
            st4, during = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st4, 200)
            self.assertGreater(len(during["shelves"]), 0)  # never emptied!
            self.assertTrue(during["cache"]["stale"])
            self.assertTrue(during["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

            st5, after_owned = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st5, 200)
            titles_now = [b["title"] for b in after_owned["shelves"][0]["books"]]
            self.assertIn("Dune", titles_now)
            self.assertNotIn("Foundation", titles_now)
            self.assertFalse(after_owned["cache"]["stale"])

        # Changing ABS identity isolates cache scope (cannot leak old ABS-filtered data)
        app.set_settings({
            "audiobookshelf": {"enabled": True, "url": "http://abs-b.local", "apiKey": "tok-b", "libraryId": "lib-2"},
        })
        with patch.object(app, "discover_librivox", return_value=books), \
             patch.object(app, "_abs_request", return_value={"results": []}):
            st6, new_scope = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st6, 200)
            self.assertEqual(new_scope["shelves"], [])
            self.assertTrue(new_scope["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st7, rebuilt = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st7, 200)
            self.assertEqual(len(rebuilt["shelves"][0]["books"]), 3)

        # Changing enabled discover sources isolates cache scope (cannot leak disabled source)
        app.set_settings({"sources": {"librivox": False, "fullaudiobooks": True, "goldenaudiobooks": False}})
        with patch.object(app, "discover_fullaudiobooks", return_value=[_book("fullaudiobooks", "fb-1", "Neuromancer")]):
            st8, src_changed = self._req("/api/discover?view=overview&source=all")
            self.assertEqual(st8, 200)
            self.assertEqual(src_changed["enabled_sources"], ["fullaudiobooks"])
            self.assertEqual(src_changed["shelves"], [])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st9, full_only = self._req("/api/discover?view=overview&source=all")
            self.assertEqual(st9, 200)
            self.assertTrue(all(sh["source"] == "fullaudiobooks" for sh in full_only["shelves"]))

    def test_partial_failure_retries_automatically_after_backoff_before_24h(self):
        app.set_settings({"sources": {"fullaudiobooks": True, "librivox": True, "goldenaudiobooks": False}})
        clock = [1700020000.0]
        full_calls = [0]
        full_should_fail = [False]

        def full_fn(shelf="popular", genre="", limit=20, refresh=False):
            full_calls[0] += 1
            if full_should_fail[0]:
                raise RuntimeError("fullaudiobooks temporary 503")
            return [_book("fullaudiobooks", f"fb-{full_calls[0]}-{shelf}", f"Full Gen {full_calls[0]} {shelf}")]

        def lv_fn(shelf="popular", genre="", limit=20, refresh=False):
            return [_book("librivox", f"lv-{shelf}", f"LV {shelf}")]

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_fullaudiobooks", side_effect=full_fn), \
             patch.object(app, "discover_librivox", side_effect=lv_fn):
            # Initial healthy snapshot
            self._req("/api/discover?view=new&source=all")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(full_calls[0], 1)

            # Trigger partial failure (fullaudiobooks fails, librivox succeeds)
            clock[0] += 10.0
            full_should_fail[0] = True
            self._req("/api/discover?view=new&source=all&refresh=1")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(full_calls[0], 2)

            st_p, partial = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st_p, 200)
            self.assertIn("fullaudiobooks", partial["errors"])
            self.assertFalse(partial["cache"]["refreshing"])

            # Still inside backoff (+30s < 60s): no retry storm on GET or scheduler
            clock[0] += 30.0
            st_mid, mid = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st_mid, 200)
            self.assertFalse(mid["cache"]["refreshing"])
            self.assertEqual(app.discover_run_due_refreshes(include_default=False), [])
            self.assertEqual(full_calls[0], 2)

            # Advance past backoff (+35s => total +65s, well under 24h!) -> automatic retry recovers failed provider
            clock[0] += 35.0
            full_should_fail[0] = False
            st_due, due = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st_due, 200)
            self.assertTrue(due["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(full_calls[0], 3)

            st_ok, recovered = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st_ok, 200)
            self.assertEqual(recovered["errors"], {})
            self.assertIsNone(recovered["cache"]["last_error"])
            self.assertIn("Full Gen 3", recovered["shelves"][0]["books"][0]["title"])

            # Also verify scheduler independently retries a partial failure after backoff (<24h)
            clock[0] += 10.0
            full_should_fail[0] = True
            self._req("/api/discover?view=new&source=all&refresh=1")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(full_calls[0], 4)

            clock[0] += 65.0
            full_should_fail[0] = False
            sched = app.discover_run_due_refreshes(include_default=False)
            self.assertEqual(len(sched), 1)
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(full_calls[0], 5)
            st_ok2, recovered2 = self._req("/api/discover?view=new&source=all")
            self.assertEqual(st_ok2, 200)
            self.assertEqual(recovered2["errors"], {})

    def test_repeated_owned_refresh_does_not_postpone_original_24h_catalogue_deadline_and_migrates_legacy(self):
        clock = [1700030000.0]
        cat_calls = [0]
        owned_title = ["Dune"]

        def lv_fn(shelf="popular", genre="", limit=20, refresh=False):
            if shelf == "popular":
                cat_calls[0] += 1
            return [
                _book("librivox", "b1", "Dune", author="Frank Herbert"),
                _book("librivox", f"b2-{cat_calls[0]}", f"Catalogue Gen {cat_calls[0]}", author="Isaac Asimov"),
            ]

        def abs_fn(cfg, method, path, payload=None, timeout=30):
            return {"results": [{"media": {"metadata": {"title": owned_title[0], "authorName": "Frank Herbert", "seriesName": ""}}}]}

        app.set_settings({
            "sources": {"librivox": True, "fullaudiobooks": False, "goldenaudiobooks": False},
            "audiobookshelf": {"enabled": True, "url": "http://abs-age.local", "apiKey": "tok-age", "libraryId": "lib-1"},
        })

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_librivox", side_effect=lv_fn), \
             patch.object(app, "_abs_request", side_effect=abs_fn):
            # Initial catalogue build at T0
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(cat_calls[0], 1)

            # T0 + 10h: owned invalidation -> owned-only refresh updates updated_at without touching catalogue_updated_at
            clock[0] += 10 * 3600.0
            owned_title[0] = "Foundation"
            app.owned_invalidate()
            st1, r1 = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st1, 200)
            self.assertTrue(r1["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(cat_calls[0], 1, "Owned-only refresh must not refetch catalogues")

            # T0 + 20h: another owned invalidation -> still no catalogue fetch
            clock[0] += 10 * 3600.0
            owned_title[0] = "Dune"
            app.owned_invalidate()
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(cat_calls[0], 1)

            # Verify response updated_at advanced to ~T0+20h while still fresh at T0+23h59m59s
            clock[0] = 1700030000.0 + 86399.0
            st_pre, pre = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_pre, 200)
            self.assertFalse(pre["cache"]["stale"])
            self.assertFalse(pre["cache"]["refreshing"])
            self.assertGreater(pre["cache"]["updated_at"], 1700030000.0 + 19 * 3600.0)

            # T0 + 24h + 1s (only 4h after last owned refresh!) -> original 24h catalogue deadline MUST fire!
            clock[0] = 1700030000.0 + 86401.0
            st_due, due = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_due, 200)
            self.assertTrue(due["cache"]["stale"])
            self.assertTrue(due["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(cat_calls[0], 2, "Repeated owned refreshes must not postpone 24h catalogue fetch")

            st_gen2, gen2 = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_gen2, 200)
            titles2 = [b["title"] for b in gen2["shelves"][0]["books"]]
            self.assertIn("Catalogue Gen 2", titles2)

            # Legacy snapshot migration: strip catalogue_updated_at on disk, reload, verify safe migration
            snap_files = list((self.cfg_dir / "discover_cache" / "snapshots").glob("*.json"))
            self.assertEqual(len(snap_files), 1)
            raw_snap = json.loads(snap_files[0].read_text(encoding="utf-8"))
            raw_snap.pop("catalogue_updated_at", None)
            snap_files[0].write_text(json.dumps(raw_snap), encoding="utf-8")
            app._discover_reset_state(clear_disk=False)

            st_mig, mig = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_mig, 200)
            self.assertFalse(mig["cache"]["stale"])
            self.assertFalse(mig["cache"]["refreshing"])
            self.assertEqual(cat_calls[0], 2)

    def test_full_build_catalogue_succeeds_with_abs_failure_preserves_same_scope_owned_and_retries(self):
        clock = [1700040000.0]
        gen = [1]
        abs_fail = [False]
        abs_calls = [0]
        cat_calls = [0]

        def lv_fn(shelf="popular", genre="", limit=20, refresh=False):
            if shelf == "popular":
                cat_calls[0] += 1
            items = [
                _book("librivox", "b-dune", "Dune", author="Frank Herbert"),
                _book("librivox", "b-found", "Foundation", author="Isaac Asimov"),
            ]
            if gen[0] >= 2:
                items.append(_book("librivox", "b-hyp", "Hyperion", author="Dan Simmons"))
            return items

        def abs_fn(cfg, method, path, payload=None, timeout=30):
            abs_calls[0] += 1
            if abs_fail[0]:
                raise RuntimeError("GET https://abs-secret.local/api?token=SECRET_ABS_TOK connection refused")
            return {"results": [{"media": {"metadata": {"title": "Dune", "authorName": "Frank Herbert", "seriesName": ""}}}]}

        app.set_settings({
            "sources": {"librivox": True, "fullaudiobooks": False, "goldenaudiobooks": False},
            "audiobookshelf": {"enabled": True, "url": "http://abs-fail.local", "apiKey": "tok-acct-1", "libraryId": "lib-1"},
        })

        with patch.object(app, "_discover_now", side_effect=lambda: clock[0]), \
             patch.object(app, "discover_librivox", side_effect=lv_fn), \
             patch.object(app, "_abs_request", side_effect=abs_fn):
            # Initial healthy build hides Dune
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st1, healthy = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st1, 200)
            self.assertTrue(healthy["owned_checked"])
            self.assertNotIn("Dune", [b["title"] for b in healthy["shelves"][0]["books"]])
            self.assertIsNone(healthy["cache"]["last_error"])

            # Next day full refresh: catalogue succeeds with Gen 2 (adds Hyperion), ABS fails!
            clock[0] += 86401.0
            gen[0] = 2
            abs_fail[0] = True
            st_trig, _ = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_trig, 200)
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            abs_calls_after_fail = abs_calls[0]
            cat_calls_after_fail = cat_calls[0]

            st2, after_abs_fail = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st2, 200)
            titles2 = [b["title"] for b in after_abs_fail["shelves"][0]["books"]]
            # Healthy catalogue update accepted (Hyperion present), AND Dune stays hidden (same-scope owned preserved)!
            self.assertIn("Hyperion", titles2)
            self.assertIn("Foundation", titles2)
            self.assertNotIn("Dune", titles2, "Owned book must not silently reappear on ABS failure")
            self.assertTrue(after_abs_fail["owned_checked"])
            self.assertTrue(after_abs_fail["cache"]["stale"])
            self.assertFalse(after_abs_fail["cache"]["refreshing"])
            self.assertIsNotNone(after_abs_fail["cache"]["last_error"])
            self.assertIn("Audiobookshelf", after_abs_fail["cache"]["last_error"])
            for leaked in ("https://", "abs-secret.local", "SECRET_ABS_TOK", "token="):
                self.assertNotIn(leaked, after_abs_fail["cache"]["last_error"])

            # Within backoff (+30s): no ABS retry storm
            clock[0] += 30.0
            st_mid, mid = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_mid, 200)
            self.assertFalse(mid["cache"]["refreshing"])
            self.assertEqual(abs_calls[0], abs_calls_after_fail)

            # Past backoff (+35s, <24h) and ABS recovers -> bounded owned-only retry runs (no catalogue refetch!)
            clock[0] += 35.0
            abs_fail[0] = False
            st_retry, retrying = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_retry, 200)
            self.assertTrue(retrying["cache"]["refreshing"])
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            self.assertEqual(cat_calls[0], cat_calls_after_fail, "ABS recovery should use owned-only retry")
            self.assertGreater(abs_calls[0], abs_calls_after_fail)

            st_rec, rec = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_rec, 200)
            self.assertFalse(rec["cache"]["stale"])
            self.assertIsNone(rec["cache"]["last_error"])
            self.assertNotIn("Dune", [b["title"] for b in rec["shelves"][0]["books"]])

            # Token rotation on SAME URL/library + ABS failure -> MUST NOT fallback to old account hiding!
            abs_fail[0] = True
            app.set_settings({
                "audiobookshelf": {"enabled": True, "url": "http://abs-fail.local", "apiKey": "tok-acct-2", "libraryId": "lib-1"},
            })
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))
            st_rot, rot = self._req("/api/discover?view=popular&source=librivox")
            self.assertEqual(st_rot, 200)
            self.assertFalse(rot["owned_checked"])
            self.assertIn("Dune", [b["title"] for b in rot["shelves"][0]["books"]], "Must not inherit prior account hiding")
            self.assertIsNotNone(rot["cache"]["last_error"])
            self.assertTrue(rot["cache"]["stale"])


if __name__ == "__main__":
    unittest.main()
