"""Comprehensive offline tests for Reverb's progressive multi-source search jobs API
and Web UI progressive search + Discover cache client behavior.

Covers:
- GET /api/info and /api/client/info capabilities: {"progressive_search": true}
- Fast POST 202 /api/search/jobs & /api/client/search/jobs
- Real HTTP incremental visibility: fast source visible while slow source is still blocked, then final union
- Slow ABS owned_index and TorBox badges never delay first source publication (no fabricated in_library)
- Partial source failure does not suppress other sources; errors sanitized & never leak query/secrets/URLs/paths
- Deduplication by (source, source_id), audiobook filtering, deterministic ordering
- Zero enabled sources completes immediately (done=true)
- Cancel (DELETE) returns 200 done=true and rejects late results from in-flight providers
- Deadline timeout marks remaining sources timed out and rejects late results
- TTL expiry returns 404
- Key ownership isolation (cross-key 404, anon vs key 404, key revocation invalidates jobs)
- Admission bounds (per-owner 429, global 503) & shared bounded worker pool reuse
- Legacy GET /api/search and /api/client/search preserved unchanged
- Real Node.js execution of extracted web UI JS for progressive search, query-race fencing/DELETE,
  legacy fallback, and Discover refresh/polling behavior
"""
import concurrent.futures
import importlib.util
import json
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

spec = importlib.util.spec_from_file_location("reverb", Path(__file__).resolve().parents[1] / "app.py")
assert spec is not None and spec.loader is not None
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


def _sbook(source, sid, title, author="Frank Herbert", **extra):
    base = {
        "source": source,
        "source_id": sid,
        "title": title,
        "author": author,
        "narrator": "",
        "duration_sec": 3600,
        "cover_url": "",
        "audio_url": "",
        "chapter_urls": [],
        "language": "English",
        "category": "",
        "description": "",
    }
    base.update(extra)
    return base


class _HTTPSearchMixin:
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="reverb-search-test-")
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
        app._search_jobs_reset_state()
        app.owned_invalidate(mark_discover=False)
        self.server = app.ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        app._search_jobs_reset_state()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3.0)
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
                return resp.status, json.loads(resp.read().decode("utf-8")), dict(resp.headers)
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            return e.code, parsed, dict(e.headers)


class ProgressiveSearchTests(_HTTPSearchMixin, unittest.TestCase):
    def test_capabilities_advertised_on_info_and_client_info(self):
        st, info, _ = self._req("/api/info")
        self.assertEqual(st, 200)
        self.assertEqual(info.get("capabilities"), {"progressive_search": True, "cancel_download": True})

        st_unauth, _, _ = self._req("/api/client/info")
        self.assertEqual(st_unauth, 401)

        key = app.create_access_key("Yarn")["key"]
        st_cli, cli_info, _ = self._req("/api/client/info", headers={"Authorization": f"Bearer {key}"})
        self.assertEqual(st_cli, 200)
        self.assertEqual(cli_info.get("capabilities"), {"progressive_search": True, "cancel_download": True})

    def test_real_http_first_source_visible_while_slow_source_blocked_then_union(self):
        app.set_settings({"sources": {"librivox": True, "audiobookbay": True}})
        slow_release = threading.Event()
        slow_entered = threading.Event()

        def fast_lv(q, limit=20):
            return [_sbook("librivox", "lv-1", "Dune"), _sbook("librivox", "lv-1", "Dune Duplicate"), _sbook("librivox", "lv-vid", "Dune 1080p")]

        def slow_abb(q, limit=20):
            slow_entered.set()
            slow_release.wait(timeout=5.0)
            return [_sbook("audiobookbay", "abb-1", "Children of Dune"), _sbook("audiobookbay", "abb-2", "Dune Messiah")]

        try:
            with patch.object(app, "search_librivox", side_effect=fast_lv), \
                 patch.object(app, "search_audiobookbay", side_effect=slow_abb):
                t0 = time.monotonic()
                st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
                dt = time.monotonic() - t0
                self.assertEqual(st, 202)
                self.assertLess(dt, 0.3, f"POST /api/search/jobs blocked for {dt:.3f}s")
                sid = init_snap["search_id"]
                self.assertRegex(sid, r"^[a-f0-9]{32}$")
                self.assertIn("librivox", init_snap["pending_sources"] + init_snap["completed_sources"])
                self.assertIn("audiobookbay", init_snap["pending_sources"])
                self.assertFalse(init_snap["done"])

                # Wait until slow provider is genuinely blocked and fast provider published
                self.assertTrue(slow_entered.wait(timeout=3.0))
                partial = None
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    st_p, snap, _ = self._req(f"/api/search/jobs/{sid}")
                    self.assertEqual(st_p, 200)
                    if snap["books"]:
                        partial = snap
                        break
                    time.sleep(0.02)

                self.assertIsNotNone(partial, "Fast source was not visible while slow source remained blocked")
                self.assertFalse(partial["done"])
                self.assertEqual(partial["completed_sources"], ["librivox"])
                self.assertEqual(partial["pending_sources"], ["audiobookbay"])
                # Deduped and audiobook-filtered
                self.assertEqual([(b["source"], b["source_id"]) for b in partial["books"]], [("librivox", "lv-1")])

                # Release slow provider -> final union in deterministic order
                slow_release.set()
                final = None
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    st_f, snap, _ = self._req(f"/api/search/jobs/{sid}")
                    self.assertEqual(st_f, 200)
                    if snap["done"]:
                        final = snap
                        break
                    time.sleep(0.02)

                self.assertIsNotNone(final)
                self.assertTrue(final["done"])
                self.assertEqual(final["pending_sources"], [])
                self.assertEqual(set(final["completed_sources"]), {"librivox", "audiobookbay"})
                self.assertEqual(
                    [(b["source"], b["source_id"], b["title"]) for b in final["books"]],
                    [
                        ("librivox", "lv-1", "Dune"),
                        ("audiobookbay", "abb-1", "Children of Dune"),
                        ("audiobookbay", "abb-2", "Dune Messiah"),
                    ],
                )
        finally:
            slow_release.set()

    def test_slow_abs_owned_index_and_torbox_do_not_delay_first_results(self):
        app.set_settings({
            "sources": {"librivox": True},
            "audiobookshelf": {"enabled": True, "url": "http://abs.local", "apiKey": "secret-abs", "libraryId": "lib1"},
            "torbox": {"enabled": True, "apiKey": "secret-tb", "badge": True},
        })
        abs_release = threading.Event()
        abs_entered = threading.Event()

        def slow_owned(*a, **kw):
            abs_entered.set()
            abs_release.wait(timeout=5.0)
            return {
                "titles": {"dune": {"authors": {"frank", "herbert"}, "surnames": {"herbert"}, "series": set()}},
                "count": 1,
            }

        try:
            with patch.object(app, "owned_index", side_effect=slow_owned), \
                 patch.object(app, "search_librivox", return_value=[_sbook("librivox", "lv-dune", "Dune")]):
                t0 = time.monotonic()
                st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
                self.assertEqual(st, 202)
                self.assertLess(time.monotonic() - t0, 0.3)
                self.assertTrue(init_snap["torbox_badges"])
                sid = init_snap["search_id"]

                # First source completes and publishes even while ABS owned_index is still blocked!
                snap = None
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    _, cur, _ = self._req(f"/api/search/jobs/{sid}")
                    if cur["done"]:
                        snap = cur
                        break
                    time.sleep(0.02)
                self.assertIsNotNone(snap)
                self.assertTrue(abs_entered.wait(timeout=2.0))
                self.assertEqual(len(snap["books"]), 1)
                # Never fabricate in_library while ABS hasn't responded
                self.assertFalse(snap["books"][0]["in_library"])

                # Once background owned_index finishes, subsequent poll reflects in_library=True
                abs_release.set()
                annotated = False
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    _, cur, _ = self._req(f"/api/search/jobs/{sid}")
                    if cur["books"] and cur["books"][0].get("in_library"):
                        annotated = True
                        break
                    time.sleep(0.02)
                self.assertTrue(annotated, "Background owned annotation did not update job books")
        finally:
            abs_release.set()

    def test_one_failed_source_sanitized_no_query_leak_and_zero_enabled(self):
        app.set_settings({"sources": {"librivox": True, "fullaudiobooks": True}})
        secret_query = "UltraSecretQueryToken99"

        def fail_full(q, limit=20):
            raise RuntimeError(f"GET https://fullaudiobooks.com/search?q={q}&token=XYZ failed at /data/config/app.py")

        with patch.object(app, "search_fullaudiobooks", side_effect=fail_full), \
             patch.object(app, "search_librivox", return_value=[_sbook("librivox", "lv-ok", "Found Book")]):
            st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": secret_query, "source": "all"})
            self.assertEqual(st, 202)
            sid = init_snap["search_id"]
            final = None
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                _, cur, _ = self._req(f"/api/search/jobs/{sid}")
                if cur["done"]:
                    final = cur
                    break
                time.sleep(0.02)
            self.assertIsNotNone(final)
            self.assertEqual(len(final["books"]), 1)
            self.assertIn("fullaudiobooks", final["errors"])
            err = final["errors"]["fullaudiobooks"]
            for forbidden in (secret_query, "https://", "fullaudiobooks.com", "token=", "XYZ", "/data/config"):
                self.assertNotIn(forbidden, err)

        # Zero enabled sources -> done immediately
        app.set_settings({"sources": {k: False for k in ("fullaudiobooks", "goldenaudiobooks", "librivox", "irc", "knaben", "limetorrents", "audiobookbay", "piratebay")}})
        st0, snap0, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
        self.assertEqual(st0, 202)
        self.assertTrue(snap0["done"])
        self.assertEqual(snap0["pending_sources"], [])
        self.assertEqual(snap0["completed_sources"], [])
        self.assertEqual(snap0["books"], [])

        # Empty query -> 400
        st_bad, _, _ = self._req("/api/search/jobs", method="POST", body={"q": "   ", "source": "all"})
        self.assertEqual(st_bad, 400)

    def test_cancel_deadline_ttl_and_late_result_rejection(self):
        app.set_settings({"sources": {"librivox": True}})
        clock = [1000.0]
        release1 = threading.Event()
        entered1 = threading.Event()
        finished1 = threading.Event()

        def slow_lv1(q, limit=20):
            entered1.set()
            release1.wait(timeout=5.0)
            try:
                return [_sbook("librivox", "late-1", "Late Book")]
            finally:
                finished1.set()

        try:
            with patch.object(app, "_search_now", side_effect=lambda: clock[0]), \
                 patch.object(app, "search_librivox", side_effect=slow_lv1):
                st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
                self.assertEqual(st, 202)
                sid = init_snap["search_id"]
                self.assertTrue(entered1.wait(timeout=3.0))

                # Cancel via DELETE -> returns 200 done=true
                st_del, cancelled, _ = self._req(f"/api/search/jobs/{sid}", method="DELETE")
                self.assertEqual(st_del, 200)
                self.assertTrue(cancelled["done"])
                self.assertEqual(cancelled["pending_sources"], [])

                # Release provider AFTER cancel -> late result must NOT appear
                release1.set()
                self.assertTrue(finished1.wait(timeout=3.0))
                time.sleep(0.05)
                st_after, after, _ = self._req(f"/api/search/jobs/{sid}")
                self.assertEqual(st_after, 200)
                self.assertEqual(after["books"], [])
                self.assertTrue(after["done"])

                # Advance clock past TTL -> 404 on GET and DELETE
                clock[0] += app.SEARCH_JOB_TTL_SEC + 1.0
                st_exp, _, _ = self._req(f"/api/search/jobs/{sid}")
                self.assertEqual(st_exp, 404)
                st_exp_del, _, _ = self._req(f"/api/search/jobs/{sid}", method="DELETE")
                self.assertEqual(st_exp_del, 404)
        finally:
            release1.set()

        # Deadline timeout rejects late results
        release2 = threading.Event()
        entered2 = threading.Event()
        finished2 = threading.Event()

        def slow_lv2(q, limit=20):
            entered2.set()
            release2.wait(timeout=5.0)
            try:
                return [_sbook("librivox", "late-2", "After Deadline Book")]
            finally:
                finished2.set()

        try:
            with patch.object(app, "_search_now", side_effect=lambda: clock[0]), \
                 patch.object(app, "search_librivox", side_effect=slow_lv2):
                st, init2, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
                self.assertEqual(st, 202)
                sid2 = init2["search_id"]
                self.assertTrue(entered2.wait(timeout=3.0))

                clock[0] += app.SEARCH_JOB_DEADLINE_SEC + 1.0
                st_to, timed_out, _ = self._req(f"/api/search/jobs/{sid2}")
                self.assertEqual(st_to, 200)
                self.assertTrue(timed_out["done"])
                self.assertEqual(timed_out["pending_sources"], [])
                self.assertIn("librivox", timed_out["errors"])

                release2.set()
                self.assertTrue(finished2.wait(timeout=3.0))
                time.sleep(0.05)
                _, post_to, _ = self._req(f"/api/search/jobs/{sid2}")
                self.assertEqual(post_to["books"], [])
        finally:
            release2.set()

    def test_key_ownership_cross_key_isolation_and_revocation(self):
        app.set_settings({"sources": {"librivox": True}})
        k1 = app.create_access_key("Device A")
        k2 = app.create_access_key("Device B")

        # Client alias requires key
        st_no, _, _ = self._req("/api/client/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
        self.assertEqual(st_no, 401)

        with patch.object(app, "search_librivox", return_value=[_sbook("librivox", "lv-k1", "Private Search Book")]):
            st, snap, _ = self._req(
                "/api/client/search/jobs",
                method="POST",
                body={"q": "Dune", "source": "all"},
                headers={"Authorization": f"Bearer {k1['key']}"},
            )
            self.assertEqual(st, 202)
            sid = snap["search_id"]
            # Never expose key or raw auth metadata
            self.assertNotIn("owner", snap)
            self.assertNotIn(k1["key"], json.dumps(snap))

            # Owner key A can read
            st_ok, _, _ = self._req(f"/api/client/search/jobs/{sid}", headers={"Authorization": f"Bearer {k1['key']}"})
            self.assertEqual(st_ok, 200)

            # Other key B gets 404 on GET and DELETE
            st_b_get, _, _ = self._req(f"/api/client/search/jobs/{sid}", headers={"Authorization": f"Bearer {k2['key']}"})
            self.assertEqual(st_b_get, 404)
            st_b_del, _, _ = self._req(f"/api/client/search/jobs/{sid}", method="DELETE", headers={"Authorization": f"Bearer {k2['key']}"})
            self.assertEqual(st_b_del, 404)

            # Anonymous web caller gets 404 for key A's job
            st_anon, _, _ = self._req(f"/api/search/jobs/{sid}")
            self.assertEqual(st_anon, 404)

            # Revoke key A -> key A gets 401 and job is purged from store
            st_rev, _, _ = self._req(f"/api/keys/{k1['id']}", method="DELETE")
            self.assertEqual(st_rev, 200)
            st_rev_get, _, _ = self._req(f"/api/client/search/jobs/{sid}", headers={"Authorization": f"Bearer {k1['key']}"})
            self.assertEqual(st_rev_get, 401)
            with app._search_jobs_lock:
                self.assertNotIn(sid, app._search_jobs)

    def test_admission_limits_shared_pool_and_legacy_search_unchanged(self):
        app.set_settings({"sources": {"librivox": True}})
        k1 = app.create_access_key("User 1")["key"]
        k2 = app.create_access_key("User 2")["key"]
        k3 = app.create_access_key("User 3")["key"]
        release = threading.Event()

        def block_lv(q, limit=20):
            release.wait(timeout=5.0)
            return [_sbook("librivox", "lv-b", "Blocked Book")]

        try:
            with patch.object(app, "SEARCH_JOB_MAX_ACTIVE_PER_OWNER", 2), \
                 patch.object(app, "SEARCH_JOB_MAX_ACTIVE_GLOBAL", 3), \
                 patch.object(app, "search_librivox", side_effect=block_lv):
                pool_before = app._get_search_pool()
                st1, _, _ = self._req("/api/client/search/jobs", method="POST", body={"q": "a"}, headers={"Authorization": f"Bearer {k1}"})
                st2, _, _ = self._req("/api/client/search/jobs", method="POST", body={"q": "b"}, headers={"Authorization": f"Bearer {k1}"})
                self.assertEqual((st1, st2), (202, 202))

                # 3rd active job for same owner -> 429
                st3, _, hdr3 = self._req("/api/client/search/jobs", method="POST", body={"q": "c"}, headers={"Authorization": f"Bearer {k1}"})
                self.assertEqual(st3, 429)
                self.assertIn("Retry-After", hdr3)

                # Different owner takes global slot 3 -> 202
                st4, _, _ = self._req("/api/client/search/jobs", method="POST", body={"q": "d"}, headers={"Authorization": f"Bearer {k2}"})
                self.assertEqual(st4, 202)

                # 3rd owner exceeds global active cap -> 503
                st5, _, hdr5 = self._req("/api/client/search/jobs", method="POST", body={"q": "e"}, headers={"Authorization": f"Bearer {k3}"})
                self.assertEqual(st5, 503)
                self.assertIn("Retry-After", hdr5)

                # Shared bounded executor is reused across jobs
                self.assertIs(app._get_search_pool(), pool_before)
        finally:
            release.set()

        # Legacy GET /api/search and /api/client/search remain unchanged
        with patch.object(app, "search_librivox", return_value=[_sbook("librivox", "lv-leg", "Legacy Result")]):
            st_leg, leg, _ = self._req("/api/search?q=Legacy&source=librivox")
            self.assertEqual(st_leg, 200)
            self.assertEqual([b["title"] for b in leg["books"]], ["Legacy Result"])
            self.assertIn("errors", leg)
            self.assertIn("torbox_badges", leg)

            st_leg_cli, leg_cli, _ = self._req("/api/client/search?q=Legacy&source=librivox", headers={"Authorization": f"Bearer {k1}"})
            self.assertEqual(st_leg_cli, 200)
            self.assertEqual([b["title"] for b in leg_cli["books"]], ["Legacy Result"])

    def test_web_ui_progressive_search_race_legacy_fallback_and_discover_polling_in_node(self):
        if shutil.which("node") is None:
            self.skipTest("node not installed")
        m = re.search(r"<script>(.*?)</script>", app.HTML, re.S)
        self.assertIsNotNone(m)
        js_code = m.group(1)

        # Strip auto-boot lines at the end so we can drive functions deterministically in Node
        boot_idx = js_code.rfind("route();")
        self.assertGreater(boot_idx, 0)
        harness_js = js_code[:boot_idx] + r"""
// ---- Test Harness ----
async function runTests() {
  const assert = require('assert');
  const calls = [];
  let fetchImpl = null;
  global.fetch = async (url, opts) => {
    calls.push({ url, method: (opts && opts.method) || 'GET', body: opts && opts.body });
    return fetchImpl(url, opts || {});
  };

  // 1. Progressive search: partial rows visible + pending status + query replacement cancels old job & fences late poll
  state.settings = { sources: { librivox: true, audiobookbay: true } };
  state.info = null;
  state.progressiveSearch = null;
  state.query = '';
  state.source = 'all';

  let pollResolveJob1 = null;
  fetchImpl = async (url, opts) => {
    if (url === '/api/info') return jsonResp(200, { capabilities: { progressive_search: true } });
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      const b = JSON.parse(opts.body);
      if (b.q === 'first') {
        return jsonResp(202, {
          search_id: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
          books: [{ source: 'librivox', source_id: '1', title: 'First Partial', author: 'Auth A' }],
          errors: {},
          pending_sources: ['audiobookbay'],
          completed_sources: ['librivox'],
          done: false,
          torbox_badges: false
        });
      }
      return jsonResp(202, {
        search_id: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
        books: [{ source: 'librivox', source_id: '2', title: 'Second Final', author: 'Auth B' }],
        errors: {},
        pending_sources: [],
        completed_sources: ['librivox'],
        done: true,
        torbox_badges: false
      });
    }
    if (url === '/api/search/jobs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' && (!opts.method || opts.method === 'GET')) {
      return new Promise(res => { pollResolveJob1 = () => res(jsonResp(200, {
        search_id: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
        books: [{ source: 'librivox', source_id: '99', title: 'STALE OLD RESULT', author: 'Old' }],
        errors: {},
        pending_sources: [],
        completed_sources: ['librivox', 'audiobookbay'],
        done: true,
        torbox_badges: false
      })); });
    }
    if (url.startsWith('/api/search/jobs/') && opts.method === 'DELETE') {
      return jsonResp(200, { done: true });
    }
    return jsonResp(200, {});
  };

  await renderHome();
  await doSearch('first');
  // Partial rows rendered immediately while audiobookbay still pending!
  assert.ok($('#results').innerHTML.includes('First Partial'), 'Partial row should render immediately');
  assert.ok($('#results').innerHTML.includes('AudioBook Bay'), 'Pending source should show in status');

  // Trigger scheduled 500ms poll for job 1, then immediately replace with query 'second' before poll resolves
  flushTimers();
  await doSearch('second');
  assert.ok(calls.some(c => c.method === 'DELETE' && c.url.includes('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')), 'Replacing query must best-effort DELETE old job');
  if (pollResolveJob1) pollResolveJob1();
  await Promise.resolve();
  await Promise.resolve();
  assert.ok($('#results').innerHTML.includes('Second Final'), 'New query results must render');
  assert.ok(!$('#results').innerHTML.includes('STALE OLD RESULT'), 'Late old poll response must be fenced');

  // 2. Poll failure preserves partial rows instead of empty error page
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      return jsonResp(202, {
        search_id: 'cccccccccccccccccccccccccccccccc',
        books: [{ source: 'librivox', source_id: '3', title: 'Keep Me Partial', author: 'Auth C' }],
        errors: {},
        pending_sources: ['audiobookbay'],
        completed_sources: ['librivox'],
        done: false,
        torbox_badges: false
      });
    }
    if (url === '/api/search/jobs/cccccccccccccccccccccccccccccccc') {
      return jsonResp(500, { error: 'Temporary failure' });
    }
    return jsonResp(200, {});
  };
  await doSearch('keeppartial');
  flushTimers();
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  assert.ok($('#results').innerHTML.includes('Keep Me Partial'), 'Partial rows must survive poll error');
  const statusOut = ($('#searchStatusWrap') ? $('#searchStatusWrap').innerHTML : '') + $('#results').innerHTML;
  assert.ok(statusOut.includes('Temporary failure'), 'Error notice must be shown alongside partial rows');

  // 3. Legacy server fallback when capabilities.progressive_search is absent
  state.info = null;
  state.progressiveSearch = null;
  calls.length = 0;
  fetchImpl = async (url) => {
    if (url === '/api/info') return jsonResp(200, { name: 'Reverb', version: '0.5.3' });
    if (url.startsWith('/api/search?')) return jsonResp(200, { books: [{ source: 'librivox', source_id: 'leg1', title: 'Legacy Book', author: 'Auth L' }], errors: {}, torbox_badges: false });
    return jsonResp(200, {});
  };
  await doSearch('legacy');
  assert.ok(calls.some(c => c.url.startsWith('/api/search?')), 'Legacy server must use GET /api/search');
  assert.ok(!calls.some(c => c.url === '/api/search/jobs'), 'Legacy server must not POST /api/search/jobs');
  assert.ok($('#results').innerHTML.includes('Legacy Book'));

  // 4. Discover: Refresh sends refresh=1 ONCE, retains shelves, polls without refresh=1 until refreshing=false
  calls.length = 0;
  let discStep = 0;
  fetchImpl = async (url) => {
    if (url.startsWith('/api/discover?')) {
      discStep++;
      if (discStep === 1) {
        return jsonResp(200, {
          shelves: [{ id: 's1', title: 'Popular', subtitle: '', source: 'librivox', view: 'popular', books: [{ source: 'librivox', source_id: 'd1', title: 'Cached Shelf Book', author: 'Auth D' }] }],
          errors: {},
          cache: { updated_at: 1700000000, refreshing: false, stale: false, last_error: null }
        });
      }
      if (discStep === 2) {
        assert.ok(url.includes('refresh=1'), 'Manual refresh must send refresh=1 once');
        return jsonResp(200, {
          shelves: [{ id: 's1', title: 'Popular', subtitle: '', source: 'librivox', view: 'popular', books: [{ source: 'librivox', source_id: 'd1', title: 'Cached Shelf Book', author: 'Auth D' }] }],
          errors: {},
          cache: { updated_at: 1700000000, refreshing: true, stale: false, last_error: null }
        });
      }
      assert.ok(!url.includes('refresh=1'), 'Polling after refresh must NOT send refresh=1');
      return jsonResp(200, {
        shelves: [{ id: 's1', title: 'Popular', subtitle: '', source: 'librivox', view: 'popular', books: [{ source: 'librivox', source_id: 'd2', title: 'Fresh Shelf Book', author: 'Auth D' }] }],
        errors: {},
        cache: { updated_at: 1700000100, refreshing: false, stale: false, last_error: null }
      });
    }
    return jsonResp(200, {});
  };
  await renderDiscover(false);
  await new Promise(r => setImmediate(r));
  assert.ok(!calls[0].url.includes('refresh=1'), 'Initial Discover load must not send refresh=1');
  assert.ok($('#discoverContent').innerHTML.includes('Cached Shelf Book'));
  triggerDiscoverRefresh();
  await new Promise(r => setImmediate(r));
  // Cached shelves retained while refreshing!
  assert.ok($('#discoverContent').innerHTML.includes('Cached Shelf Book'), 'Displayed shelves must stay visible during refresh');
  assert.ok($('#discoverStatus').innerHTML.includes('Refreshing'));
  flushTimers();
  await new Promise(r => setImmediate(r));
  assert.ok($('#discoverContent').innerHTML.includes('Fresh Shelf Book'), 'Updated shelves must render after poll completes');
  console.log('NODE_UI_TESTS_OK');
}
runTests().catch(e => { console.error(e); process.exit(1); });
"""

        # Minimal DOM/browser shim for Node execution
        shim = r"""
function makeEl(id) {
  const el = {
    id: id || '',
    _html: '',
    value: '',
    disabled: false,
    textContent: '',
    dataset: {},
    style: {},
    children: [],
    classList: { _s: new Set(), add(c){this._s.add(c);}, remove(c){this._s.delete(c);}, toggle(c,v){v?this._s.add(c):this._s.delete(c);}, contains(c){return this._s.has(c);} },
    addEventListener() {},
    querySelector() { return null; },
    querySelectorAll() { return []; },
    insertAdjacentHTML() {},
    get innerHTML() { return this._html; },
    set innerHTML(v) {
      this._html = String(v);
      // Register key sub-elements by id found in markup
      const re = /id="([A-Za-z0-9_-]+)"/g;
      let m;
      while ((m = re.exec(this._html)) !== null) {
        if (!domById[m[1]]) domById[m[1]] = makeEl(m[1]);
      }
    }
  };
  return el;
}
const domById = {
  app: makeEl('app'),
  modalBackdrop: makeEl('modalBackdrop'),
  modal: makeEl('modal'),
  toast: makeEl('toast'),
  nav: makeEl('nav')
};
global.window = { addEventListener() {}, scrollTo() {} };
global.location = { hash: '#/', reload() {} };
global.localStorage = { getItem(){return '';}, setItem(){}, removeItem(){} };
global.sessionStorage = { getItem(){return '';}, setItem(){} };
global.prompt = () => '';
global.confirm = () => true;
const scheduled = [];
global.setTimeout = (fn, ms) => { const id = scheduled.length + 1; scheduled.push({ id, fn, active: true }); return id; };
global.clearTimeout = (id) => { const item = scheduled.find(x => x.id === id); if (item) item.active = false; };
global.setInterval = () => 1;
global.flushTimers = () => {
  const run = scheduled.filter(x => x.active);
  run.forEach(x => { x.active = false; });
  run.forEach(x => x.fn());
};
global.jsonResp = (status, data) => ({
  status,
  ok: status >= 200 && status < 300,
  json: async () => data
});
global.document = {
  cookie: '',
  querySelector(sel) {
    const m = /^#([A-Za-z0-9_-]+)$/.exec(sel);
    if (m) return domById[m[1]] || null;
    return null;
  },
  querySelectorAll() { return []; },
  getElementById(id) { return domById[id] || null; }
};
"""
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as f:
            f.write(shim + "\n" + harness_js)
            script_path = f.name
        try:
            proc = subprocess.run(["node", script_path], capture_output=True, text=True, timeout=15)
            self.assertEqual(proc.returncode, 0, f"Node UI test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
            self.assertIn("NODE_UI_TESTS_OK", proc.stdout)
        finally:
            Path(script_path).unlink(missing_ok=True)

    def test_real_owned_index_blocked_on_barrier_never_blocks_warm_discover_post_or_first_source(self):
        app.set_settings({
            "sources": {"librivox": True, "audiobookbay": True, "fullaudiobooks": False, "goldenaudiobooks": False},
            "audiobookshelf": {"enabled": True, "url": "http://abs-barrier.local", "apiKey": "tok-bar-1", "libraryId": "lib-1"},
        })
        app._discover_reset_state(clear_disk=True)

        # Warm up Discover cache first with fast ABS response
        fast_abs = {"results": [{"media": {"metadata": {"title": "Owned Classic", "authorName": "Jane Austen", "seriesName": ""}}}]}
        with patch.object(app, "discover_librivox", return_value=[_sbook("librivox", "d-1", "Dune"), _sbook("librivox", "d-2", "Owned Classic", author="Jane Austen")]), \
             patch.object(app, "_abs_request", return_value=fast_abs):
            self._req("/api/discover?view=popular&source=librivox")
            self.assertTrue(app.discover_wait_inflight(timeout=5.0))

        # Now block REAL owned_index inside _abs_request on a barrier
        abs_entered = threading.Event()
        abs_release = threading.Event()
        slow_abb_release = threading.Event()
        owned_result = []

        def blocked_abs_request(cfg, method, path, payload=None, timeout=30):
            abs_entered.set()
            abs_release.wait(timeout=5.0)
            return fast_abs

        def fast_lv(q, limit=20):
            return [_sbook("librivox", "lv-fast-1", "Dune")]

        def slow_abb(q, limit=20):
            slow_abb_release.wait(timeout=5.0)
            return [_sbook("audiobookbay", "abb-slow-1", "Dune Messiah")]

        bg_thread = None
        try:
            with patch.object(app, "_abs_request", side_effect=blocked_abs_request), \
                 patch.object(app, "discover_librivox", side_effect=AssertionError("warm GET must not hit upstream")), \
                 patch.object(app, "search_librivox", side_effect=fast_lv), \
                 patch.object(app, "search_audiobookbay", side_effect=slow_abb):
                # Call REAL app.owned_index(refresh=True) in background thread (NOT mocked!)
                bg_thread = threading.Thread(target=lambda: owned_result.append(app.owned_index(refresh=True)), daemon=True)
                bg_thread.start()
                self.assertTrue(abs_entered.wait(timeout=3.0), "Real owned_index did not enter _abs_request")

                # 1. Warm Discover HTTP GET must return immediately while real owned_index is blocked
                t0 = time.monotonic()
                st_d, warm_disc, _ = self._req("/api/discover?view=popular&source=librivox")
                dt_disc = time.monotonic() - t0
                self.assertEqual(st_d, 200)
                self.assertLess(dt_disc, 0.3, f"Warm Discover GET blocked {dt_disc:.3f}s behind real owned_index")
                self.assertEqual([b["title"] for b in warm_disc["shelves"][0]["books"]], ["Dune"])

                # 2. Progressive search POST must return 202 immediately while real owned_index is blocked
                t1 = time.monotonic()
                st_p, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "all"})
                dt_post = time.monotonic() - t1
                self.assertEqual(st_p, 202)
                self.assertLess(dt_post, 0.3, f"Search POST blocked {dt_post:.3f}s behind real owned_index")
                sid = init_snap["search_id"]

                # 3. First source (librivox) must publish promptly while BOTH real owned_index AND slow provider are blocked
                partial = None
                t2 = time.monotonic()
                while time.monotonic() - t2 < 2.0:
                    st_g, snap, _ = self._req(f"/api/search/jobs/{sid}")
                    self.assertEqual(st_g, 200)
                    if snap["books"]:
                        partial = snap
                        break
                    time.sleep(0.02)
                self.assertIsNotNone(partial, "First source did not publish while real owned_index was blocked")
                self.assertFalse(abs_release.is_set())
                self.assertEqual(partial["completed_sources"], ["librivox"])
                self.assertEqual(partial["books"][0]["title"], "Dune")

                abs_release.set()
                slow_abb_release.set()
                bg_thread.join(timeout=3.0)
                self.assertEqual(len(owned_result), 1)
                self.assertIsNotNone(owned_result[0])
        finally:
            abs_release.set()
            slow_abb_release.set()
            if bg_thread:
                bg_thread.join(timeout=2.0)

    def test_owned_scope_token_rotation_settings_changes_and_departed_work_rejection(self):
        # 1. Same-URL / same-library token rotation + upstream failure must NEVER return prior account's index
        app.set_settings({
            "sources": {"librivox": True},
            "audiobookshelf": {"enabled": True, "url": "http://abs-rot.local", "apiKey": "tok-acct-A", "libraryId": "lib-same"},
        })
        acct_a_items = {"results": [{"media": {"metadata": {"title": "Dune", "authorName": "Frank Herbert", "seriesName": ""}}}]}
        with patch.object(app, "_abs_request", return_value=acct_a_items):
            idx_a = app.owned_index(refresh=True)
            self.assertIsNotNone(idx_a)
            self.assertTrue(app.is_owned({"title": "Dune", "author": "Frank Herbert"}, idx_a))

        # Rotate ONLY apiKey on same URL & libraryId, and make ABS fail
        app.set_settings({
            "audiobookshelf": {"enabled": True, "url": "http://abs-rot.local", "apiKey": "tok-acct-B", "libraryId": "lib-same"},
        })
        with patch.object(app, "_abs_request", side_effect=RuntimeError("ABS 503 upstream error")):
            idx_b = app.owned_index()
            self.assertIsNone(idx_b, "Token rotation + upstream failure must never return prior account index")

        # 2. Held bg ownership refresh across same-URL token rotation: must use captured cfg and reject departed annotation
        app.set_settings({
            "sources": {"librivox": True},
            "audiobookshelf": {"enabled": True, "url": "http://abs-rot.local", "apiKey": "tok-acct-A", "libraryId": "lib-same"},
        })
        app.owned_invalidate(mark_discover=False, clear_index=True)

        abs_entered = threading.Event()
        abs_release = threading.Event()
        seen_api_keys = []

        def held_abs(cfg, method, path, payload=None, timeout=30):
            seen_api_keys.append(cfg.get("apiKey"))
            if cfg.get("apiKey") == "tok-acct-A":
                abs_entered.set()
                abs_release.wait(timeout=5.0)
                return acct_a_items
            return {"results": []}

        try:
            with patch.object(app, "_abs_request", side_effect=held_abs), \
                 patch.object(app, "search_librivox", return_value=[_sbook("librivox", "lv-dune", "Dune")]):
                st_a, snap_a, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "librivox"})
                self.assertEqual(st_a, 202)
                sid_a = snap_a["search_id"]
                self.assertTrue(abs_entered.wait(timeout=3.0))

                # Rotate token while Job A's bg ownership refresh is held in flight
                st_set, _, _ = self._req("/api/settings", method="POST", body={
                    "audiobookshelf": {"enabled": True, "url": "http://abs-rot.local", "apiKey": "tok-acct-B", "libraryId": "lib-same"},
                })
                self.assertEqual(st_set, 200)

                # Start Job B under tok-acct-B (Account B owns nothing)
                st_b, snap_b, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "librivox"})
                self.assertEqual(st_b, 202)
                sid_b = snap_b["search_id"]

                # Release Account A's held ABS request returning "Dune"
                abs_release.set()
                deadline = time.monotonic() + 3.0
                final_a = final_b = None
                while time.monotonic() < deadline:
                    _, ca, _ = self._req(f"/api/search/jobs/{sid_a}")
                    _, cb, _ = self._req(f"/api/search/jobs/{sid_b}")
                    if ca["done"] and cb["done"]:
                        final_a, final_b = ca, cb
                        break
                    time.sleep(0.02)
                time.sleep(0.1)
                _, final_a, _ = self._req(f"/api/search/jobs/{sid_a}")
                _, final_b, _ = self._req(f"/api/search/jobs/{sid_b}")

                self.assertIn("tok-acct-A", seen_api_keys)
                # Departed Account A annotation must NOT mark Job A or Job B!
                self.assertFalse(final_a["books"][0]["in_library"], "Departed ownership refresh must not annotate after token rotation")
                self.assertFalse(final_b["books"][0]["in_library"], "Account A ownership must never leak onto Account B job")
        finally:
            abs_release.set()

        # 3. Held provider work across URL change, libraryId change, and token rotation when new scope HAS cached index
        for change_name, new_abs_cfg in (
            ("url_change", {"enabled": True, "url": "http://abs-other.local", "apiKey": "tok-1", "libraryId": "lib-1"}),
            ("library_change", {"enabled": True, "url": "http://abs-base.local", "apiKey": "tok-1", "libraryId": "lib-2"}),
            ("token_rotation", {"enabled": True, "url": "http://abs-base.local", "apiKey": "tok-2", "libraryId": "lib-1"}),
        ):
            with self.subTest(change=change_name):
                app.set_settings({
                    "sources": {"librivox": True},
                    "audiobookshelf": {"enabled": True, "url": "http://abs-base.local", "apiKey": "tok-1", "libraryId": "lib-1"},
                })
                app.owned_invalidate(mark_discover=False, clear_index=True)
                prov_entered = threading.Event()
                prov_release = threading.Event()

                def held_prov(q, limit=20):
                    prov_entered.set()
                    prov_release.wait(timeout=5.0)
                    return [_sbook("librivox", "lv-cross", "Dune")]

                def abs_for_new_scope(cfg, method, path, payload=None, timeout=30):
                    # Only the NEW scope owns "Dune"; original scope owns nothing
                    if cfg.get("url") == new_abs_cfg["url"] and cfg.get("libraryId") == new_abs_cfg["libraryId"] and cfg.get("apiKey") == new_abs_cfg["apiKey"]:
                        return acct_a_items
                    return {"results": []}

                try:
                    with patch.object(app, "_abs_request", side_effect=abs_for_new_scope), \
                         patch.object(app, "search_librivox", side_effect=held_prov):
                        st1, s1, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "librivox"})
                        self.assertEqual(st1, 202)
                        sid1 = s1["search_id"]
                        self.assertTrue(prov_entered.wait(timeout=3.0))

                        # Switch ABS settings and warm the NEW scope's owned cache
                        app.set_settings({"audiobookshelf": new_abs_cfg})
                        idx_new = app.owned_index(refresh=True)
                        self.assertIsNotNone(idx_new)
                        self.assertTrue(app.is_owned({"title": "Dune", "author": "Frank Herbert"}, idx_new))

                        # Release Job 1's provider -> MUST NOT apply new scope's cached index!
                        prov_release.set()
                        done_snap = None
                        deadline = time.monotonic() + 3.0
                        while time.monotonic() < deadline:
                            _, cur, _ = self._req(f"/api/search/jobs/{sid1}")
                            if cur["done"]:
                                done_snap = cur
                                break
                            time.sleep(0.02)
                        self.assertIsNotNone(done_snap)
                        self.assertEqual(len(done_snap["books"]), 1)
                        self.assertFalse(
                            done_snap["books"][0]["in_library"],
                            f"Cross-scope cached index leaked into old job after {change_name}",
                        )
                finally:
                    prov_release.set()

    def test_physical_work_queue_bounded_across_repeated_create_cancel_and_recovers(self):
        app.set_settings({"sources": {"librivox": True}})
        k1 = app.create_access_key("Flooder 1")["key"]
        k2 = app.create_access_key("Flooder 2")["key"]
        k3 = app.create_access_key("Flooder 3")["key"]

        small_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="reverb-test-bound")
        workers_entered = threading.Barrier(2, timeout=5.0)
        workers_reached = [0]
        workers_lock = threading.Lock()
        release = threading.Event()
        provider_invocations = [0]

        def blocked_lv(q, limit=20):
            with workers_lock:
                provider_invocations[0] += 1
                workers_reached[0] += 1
                c = workers_reached[0]
            if c <= 2:
                try:
                    workers_entered.wait()
                except threading.BrokenBarrierError:
                    pass
            release.wait(timeout=5.0)
            return [_sbook("librivox", f"lv-{q}", f"Book {q}")]

        try:
            with patch.object(app, "_search_pool", small_pool), \
                 patch.object(app, "SEARCH_JOB_MAX_ACTIVE_PER_OWNER", 4), \
                 patch.object(app, "SEARCH_JOB_MAX_ACTIVE_GLOBAL", 16), \
                 patch.object(app, "SEARCH_JOB_MAX_PHYSICAL_TASKS_PER_OWNER", 4), \
                 patch.object(app, "SEARCH_JOB_MAX_PHYSICAL_TASKS", 6), \
                 patch.object(app, "search_librivox", side_effect=blocked_lv):
                # Repeated create + cancel by owner 1: fills 2 blocked workers + 2 queued tasks (4 physical slots)
                # even though visible active jobs drops to 0 after each DELETE!
                for i in range(4):
                    st_c, snap_c, _ = self._req(
                        "/api/client/search/jobs",
                        method="POST",
                        body={"q": f"flood-{i}", "source": "librivox"},
                        headers={"Authorization": f"Bearer {k1}"},
                    )
                    self.assertEqual(st_c, 202, f"Expected slot {i} accepted, got {st_c}")
                    st_d, _, _ = self._req(
                        f"/api/client/search/jobs/{snap_c['search_id']}",
                        method="DELETE",
                        headers={"Authorization": f"Bearer {k1}"},
                    )
                    self.assertEqual(st_d, 200)

                # 5th create by owner 1 MUST be rejected (429) while physical slots remain occupied!
                st_rej1, _, hdr_rej1 = self._req(
                    "/api/client/search/jobs",
                    method="POST",
                    body={"q": "flood-overflow", "source": "librivox"},
                    headers={"Authorization": f"Bearer {k1}"},
                )
                self.assertEqual(st_rej1, 429)
                self.assertIn("Retry-After", hdr_rej1)

                # Owner 2 fills remaining 2 global physical slots (4 + 2 = 6), canceling each
                for i in range(2):
                    st_c2, snap_c2, _ = self._req(
                        "/api/client/search/jobs",
                        method="POST",
                        body={"q": f"other-{i}", "source": "librivox"},
                        headers={"Authorization": f"Bearer {k2}"},
                    )
                    self.assertEqual(st_c2, 202)
                    st_d2, _, _ = self._req(
                        f"/api/client/search/jobs/{snap_c2['search_id']}",
                        method="DELETE",
                        headers={"Authorization": f"Bearer {k2}"},
                    )
                    self.assertEqual(st_d2, 200)

                # Global physical cap reached -> owner 3 explicitly rejected with 503 + Retry-After
                st_rej3, _, hdr_rej3 = self._req(
                    "/api/client/search/jobs",
                    method="POST",
                    body={"q": "global-overflow", "source": "librivox"},
                    headers={"Authorization": f"Bearer {k3}"},
                )
                self.assertEqual(st_rej3, 503)
                self.assertIn("Retry-After", hdr_rej3)

                # Physical work queue and slot counts remain strictly bounded
                stats = app._search_physical_stats()
                self.assertEqual(stats["global"], 6)
                self.assertLessEqual(small_pool._work_queue.qsize(), 4)

                # Release workers -> canceled queued wrappers skip provider fn and release all physical slots
                release.set()
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    if app._search_physical_stats()["global"] == 0:
                        break
                    time.sleep(0.02)
                self.assertEqual(app._search_physical_stats()["global"], 0, "Physical slots did not recover to 0")
                # Only the 2 workers that started before cancel invoked the provider; the 4 canceled queued items skipped!
                self.assertEqual(provider_invocations[0], 2)

                # Capacity recovered: new search succeeds and completes!
                st_rec, snap_rec, _ = self._req(
                    "/api/client/search/jobs",
                    method="POST",
                    body={"q": "recovered", "source": "librivox"},
                    headers={"Authorization": f"Bearer {k1}"},
                )
                self.assertEqual(st_rec, 202)
                done_snap = None
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    _, cur, _ = self._req(
                        f"/api/client/search/jobs/{snap_rec['search_id']}",
                        headers={"Authorization": f"Bearer {k1}"},
                    )
                    if cur["done"]:
                        done_snap = cur
                        break
                    time.sleep(0.02)
                self.assertIsNotNone(done_snap)
                self.assertEqual(done_snap["books"][0]["title"], "Book recovered")
        finally:
            release.set()
            small_pool.shutdown(wait=True)

    def test_progressive_golden_skips_blocked_chapter_probes_while_legacy_get_preserves_probing(self):
        app.set_settings({"sources": {"goldenaudiobooks": True, "librivox": False, "fullaudiobooks": False}})
        wp_posts = [
            {
                "id": 4201,
                "title": {"rendered": "Frank Herbert &#8211; Dune Audiobook"},
                "content": {
                    "rendered": (
                        '<p>A desert epic.</p>'
                        '<audio><source src="https://slow-audio.example/dune-01.mp3"></audio>'
                        '<audio><source src="https://slow-audio.example/dune-02.mp3"></audio>'
                    )
                },
                "excerpt": {"rendered": "<p>Classic sci-fi</p>"},
                "_embedded": {"wp:featuredmedia": [{"source_url": "https://img.example/dune.jpg"}]},
            }
        ]
        probe_release = threading.Event()
        probe_called = threading.Event()

        def blocked_chapter_probe(url):
            probe_called.set()
            probe_release.wait(timeout=5.0)
            return 16000 * 600  # 10 min per chapter at 128kbps

        try:
            with patch.object(app, "http_get_json", return_value=wp_posts), \
                 patch.object(app, "_chapter_total_size", side_effect=blocked_chapter_probe):
                # Progressive search uses real search_goldenaudiobooks WordPress parser WITHOUT chapter probes
                t0 = time.monotonic()
                st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": "Dune", "source": "goldenaudiobooks"})
                self.assertEqual(st, 202)
                sid = init_snap["search_id"]
                final = None
                while time.monotonic() - t0 < 2.0:
                    _, cur, _ = self._req(f"/api/search/jobs/{sid}")
                    if cur["done"]:
                        final = cur
                        break
                    time.sleep(0.02)
                self.assertIsNotNone(final, "Progressive Golden search blocked on chapter probes")
                self.assertFalse(probe_release.is_set())
                self.assertFalse(probe_called.is_set(), "Progressive Golden must not run chapter duration probes on critical path")
                self.assertEqual(len(final["books"]), 1)
                self.assertEqual(final["books"][0]["source"], "goldenaudiobooks")
                self.assertEqual(final["books"][0]["source_id"], "4201")
                self.assertEqual(len(final["books"][0]["chapter_urls"]), 2)
                self.assertIsNone(final["books"][0]["duration_sec"])

                # Legacy GET /api/search preserves duration probing semantics
                probe_release.set()
                st_leg, leg, _ = self._req("/api/search?q=Dune&source=goldenaudiobooks")
                self.assertEqual(st_leg, 200)
                self.assertTrue(probe_called.is_set(), "Legacy GET /api/search should still estimate Golden durations")
                self.assertEqual(len(leg["books"]), 1)
                self.assertIsNotNone(leg["books"][0]["duration_sec"])
                self.assertTrue(leg["books"][0]["duration_estimated"])
        finally:
            probe_release.set()

    def test_real_librivox_double_failure_surfaces_sanitized_error_keeping_other_provider_rows(self):
        app.set_settings({"sources": {"librivox": True, "fullaudiobooks": True, "goldenaudiobooks": False}})
        secret_q = "HiddenQueryPhrase77"
        archive_calls = []

        def fake_http_get_json(url, *a, **kw):
            if "archive.org" in url:
                archive_calls.append(url)
                raise RuntimeError(f"GET https://archive.org/advancedsearch.php?q={secret_q}&api_key=TOPSECRET99 failed 503")
            if "fullaudiobooks.com" in url:
                return {
                    "books": [
                        {
                            "id": "fb-keep-1",
                            "title": "Survivors Tale",
                            "author": "Jane Doe",
                            "duration": "3:00:00",
                            "coverUrl": "",
                            "audioUrl": "https://example.invalid/a.mp3",
                        }
                    ]
                }
            raise AssertionError(f"Unexpected URL: {url}")

        with patch.object(app, "http_get_json", side_effect=fake_http_get_json):
            st, init_snap, _ = self._req("/api/search/jobs", method="POST", body={"q": secret_q, "source": "all"})
            self.assertEqual(st, 202)
            sid = init_snap["search_id"]
            final = None
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                _, cur, _ = self._req(f"/api/search/jobs/{sid}")
                if cur["done"]:
                    final = cur
                    break
                time.sleep(0.02)
            self.assertIsNotNone(final)
            self.assertEqual(len(archive_calls), 2, "Real search_librivox should attempt both Archive queries")
            self.assertEqual([b["source_id"] for b in final["books"]], ["fb-keep-1"])
            self.assertIn("librivox", final["errors"], "Progressive search must surface LibriVox failure")
            err = final["errors"]["librivox"]
            for forbidden in (secret_q, "https://", "archive.org", "TOPSECRET99", "api_key="):
                self.assertNotIn(forbidden, err)

            # Legacy search_librivox default preserves non-raising [] semantics
            self.assertEqual(app.search_librivox(secret_q), [])

    def test_web_ui_pending_post_dedupe_obsolete_cancel_deadline_abort_and_captured_key_cleanup_in_node(self):
        if shutil.which("node") is None:
            self.skipTest("node not installed")
        m = re.search(r"<script>(.*?)</script>", app.HTML, re.S)
        self.assertIsNotNone(m)
        js_code = m.group(1)
        boot_idx = js_code.rfind("route();")
        self.assertGreater(boot_idx, 0)

        harness_js = js_code[:boot_idx] + r"""
async function runRegressionTests() {
  const assert = require('assert');
  const calls = [];
  let promptCalls = 0;
  let fetchImpl = null;
  global.prompt = () => { promptCalls++; return 'prompted-key'; };
  global.fetch = async (url, opts) => {
    opts = opts || {};
    calls.push({
      url,
      method: opts.method || 'GET',
      headers: { ...(opts.headers || {}) },
      body: opts.body,
      signal: opts.signal || null
    });
    return fetchImpl(url, opts);
  };

  state.settings = { sources: { librivox: true, audiobookbay: true } };
  state.info = { capabilities: { progressive_search: true } };
  state.progressiveSearch = true;
  state.query = '';
  state.source = 'all';
  await renderHome();

  // ---- Blocker 9a & 9b: held POST A duplicate guard + replacement B then A 202 => DELETE A with captured key ----
  setAuthKey('key-A');
  calls.length = 0;
  let resolvePostA = null;
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      const body = JSON.parse(opts.body);
      if (body.q === 'alpha') {
        return new Promise(res => {
          resolvePostA = () => res(jsonResp(202, {
            search_id: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
            books: [{ source: 'librivox', source_id: 'a1', title: 'Obsolete Alpha', author: 'Auth A' }],
            errors: {},
            pending_sources: ['audiobookbay'],
            completed_sources: ['librivox'],
            done: false,
            torbox_badges: false
          }));
        });
      }
      if (body.q === 'beta') {
        return jsonResp(202, {
          search_id: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
          books: [{ source: 'librivox', source_id: 'b1', title: 'Fresh Beta', author: 'Auth B' }],
          errors: {},
          pending_sources: [],
          completed_sources: ['librivox'],
          done: true,
          torbox_badges: false
        });
      }
    }
    if (url.startsWith('/api/search/jobs/') && opts.method === 'DELETE') {
      return jsonResp(200, { done: true });
    }
    return jsonResp(200, {});
  };

  const pA1 = doSearch('alpha');
  // Duplicate identical submit while POST A is still pending (before accept) => must NOT send second POST
  const pA2 = doSearch('alpha');
  await tickMicrotasks();
  const alphaPosts = calls.filter(c => c.url === '/api/search/jobs' && c.method === 'POST' && JSON.parse(c.body).q === 'alpha');
  assert.strictEqual(alphaPosts.length, 1, 'Duplicate identical submit while POST pending must send only ONE POST');

  // Switch auth key to key-B and submit replacement query B while POST A is still held
  setAuthKey('key-B');
  await doSearch('beta');
  assert.ok($('#results').innerHTML.includes('Fresh Beta'), 'Replacement query B should render');

  // Now held POST A resolves 202 => must consume JSON and DELETE job A using ORIGINAL key-A without touching B!
  resolvePostA();
  await Promise.all([pA1, pA2]);
  await tickMicrotasks();
  const delA = calls.filter(c => c.method === 'DELETE' && c.url.includes('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'));
  assert.strictEqual(delA.length, 1, 'Obsolete accepted POST A must trigger exactly one DELETE');
  assert.strictEqual(delA[0].headers['X-Reverb-Key'], 'key-A', 'Obsolete POST A cleanup must use original key-A');
  assert.ok($('#results').innerHTML.includes('Fresh Beta'), 'B UI must remain intact');
  assert.ok(!$('#results').innerHTML.includes('Obsolete Alpha'), 'Obsolete A rows must not overwrite B');
  assert.strictEqual(promptCalls, 0);

  // ---- Blocker 10a: Never-resolving POST fetch + fake clock past 120s ----
  setAuthKey('key-T1');
  calls.length = 0;
  let postHangSignal = null;
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      postHangSignal = opts.signal;
      return new Promise(() => {}); // Never resolves!
    }
    return jsonResp(200, {});
  };
  doSearch('hangpost');
  await tickMicrotasks();
  assert.ok(postHangSignal && !postHangSignal.aborted, 'POST should carry an active AbortSignal');
  advanceClock(120001);
  await tickMicrotasks();
  assert.ok(postHangSignal.aborted, '120s deadline must abort hanging POST');
  assert.ok($('#results').innerHTML.includes('timed out after 2 minutes'), 'Terminal timeout UI must render for hanging POST');

  // ---- Blocker 10b: Partial rows received, then never-resolving poll GET + fake clock past 120s ----
  setAuthKey('key-T2');
  calls.length = 0;
  let pollHangSignal = null;
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      return jsonResp(202, {
        search_id: 'dddddddddddddddddddddddddddddddd',
        books: [{ source: 'librivox', source_id: 'd1', title: 'Retained Partial Row', author: 'Auth D' }],
        errors: {},
        pending_sources: ['audiobookbay'],
        completed_sources: ['librivox'],
        done: false,
        torbox_badges: false
      });
    }
    if (url === '/api/search/jobs/dddddddddddddddddddddddddddddddd' && opts.method === undefined) {
      pollHangSignal = opts.signal;
      return new Promise(() => {}); // Never resolves!
    }
    if (url.startsWith('/api/search/jobs/') && opts.method === 'DELETE') {
      return jsonResp(200, { done: true });
    }
    return jsonResp(200, {});
  };
  await doSearch('hangpoll');
  assert.ok($('#results').innerHTML.includes('Retained Partial Row'));
  // Trigger first poll at +500ms, which hangs forever
  advanceClock(500);
  await tickMicrotasks();
  assert.ok(pollHangSignal && !pollHangSignal.aborted, 'Poll GET should carry an active AbortSignal');
  // Advance past 120s deadline
  advanceClock(120000);
  await tickMicrotasks();
  assert.ok(pollHangSignal.aborted, '120s deadline must abort hanging poll GET');
  assert.ok($('#results').innerHTML.includes('Retained Partial Row'), 'Timeout must retain partial rows');
  const status10b = ($('#searchStatusWrap') ? $('#searchStatusWrap').innerHTML : '') + $('#results').innerHTML;
  assert.ok(status10b.includes('timed out after 2 minutes'), 'Timeout notice must appear');
  const delD = calls.filter(c => c.method === 'DELETE' && c.url.includes('dddddddddddddddddddddddddddddddd'));
  assert.strictEqual(delD.length, 1, 'Timeout must best-effort DELETE accepted job once');
  assert.strictEqual(delD[0].headers['X-Reverb-Key'], 'key-T2');

  // ---- Blocker 11: Poll error & nav/replace after key A -> B uses key A, NO prompt, exactly-once DELETE, retains partials ----
  setAuthKey('key-OLD');
  calls.length = 0;
  promptCalls = 0;
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      return jsonResp(202, {
        search_id: 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',
        books: [{ source: 'librivox', source_id: 'e1', title: 'Keep On Poll Fail', author: 'Auth E' }],
        errors: {},
        pending_sources: ['audiobookbay'],
        completed_sources: ['librivox'],
        done: false,
        torbox_badges: false
      });
    }
    if (url === '/api/search/jobs/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' && !opts.method) {
      return jsonResp(500, { error: 'Upstream boom' });
    }
    if (url === '/api/search/jobs/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' && opts.method === 'DELETE') {
      // Simulate server returning 401 during cleanup: MUST NOT trigger prompt!
      return jsonResp(401, { error: 'Revoked key' });
    }
    return jsonResp(200, {});
  };
  await doSearch('pollerr');
  // Switch auth key from key-OLD to key-NEW before poll fails
  setAuthKey('key-NEW');
  advanceClock(500);
  await tickMicrotasks();
  assert.ok($('#results').innerHTML.includes('Keep On Poll Fail'), 'Partial rows must be retained on poll error');
  const status11 = ($('#searchStatusWrap') ? $('#searchStatusWrap').innerHTML : '') + $('#results').innerHTML;
  assert.ok(status11.includes('Upstream boom'), 'Poll error message must be displayed');
  // Navigate away afterwards -> must NOT send a duplicate DELETE!
  location.hash = '#/downloads';
  route();
  await tickMicrotasks();
  const delE = calls.filter(c => c.method === 'DELETE' && c.url.includes('eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'));
  assert.strictEqual(delE.length, 1, 'Poll error + subsequent nav must send DELETE exactly once');
  assert.strictEqual(delE[0].headers['X-Reverb-Key'], 'key-OLD', 'Cleanup DELETE must use captured key-OLD, not key-NEW');
  assert.strictEqual(promptCalls, 0, 'Cleanup DELETE 401 must never trigger auth prompt');

  // Also test navigation cleanup directly after key A -> B while job active
  location.hash = '#/';
  await renderHome();
  setAuthKey('key-NAV-A');
  calls.length = 0;
  fetchImpl = async (url, opts) => {
    if (url === '/api/search/jobs' && opts.method === 'POST') {
      return jsonResp(202, {
        search_id: 'ffffffffffffffffffffffffffffffff',
        books: [{ source: 'librivox', source_id: 'f1', title: 'Nav Job Book', author: 'Auth F' }],
        errors: {},
        pending_sources: ['audiobookbay'],
        completed_sources: ['librivox'],
        done: false,
        torbox_badges: false
      });
    }
    if (url.startsWith('/api/search/jobs/') && opts.method === 'DELETE') {
      return jsonResp(401, { error: 'Old key rejected' });
    }
    if (url === '/api/settings') {
      return jsonResp(200, { sources: {}, format: 'm4b', libraryPath: '/lib', indexers: {}, audiobookshelf: {}, irc: {}, torbox: {}, updates: {} });
    }
    if (url === '/api/keys') {
      return jsonResp(200, { requireKey: false, keys: [] });
    }
    return jsonResp(200, {});
  };
  await doSearch('navcleanup');
  setAuthKey('key-NAV-B');
  location.hash = '#/settings';
  route();
  await tickMicrotasks();
  const delF = calls.filter(c => c.method === 'DELETE' && c.url.includes('ffffffffffffffffffffffffffffffff'));
  assert.strictEqual(delF.length, 1, 'Navigation must send DELETE exactly once');
  assert.strictEqual(delF[0].headers['X-Reverb-Key'], 'key-NAV-A', 'Navigation cleanup must use captured key-NAV-A');
  assert.strictEqual(promptCalls, 0, 'Navigation cleanup must never prompt');

  console.log('NODE_REGRESSION_TESTS_OK');
}
runRegressionTests().catch(e => { console.error(e); process.exit(1); });
"""

        shim = r"""
function makeEl(id) {
  const el = {
    id: id || '',
    _html: '',
    value: '',
    disabled: false,
    textContent: '',
    dataset: {},
    style: {},
    children: [],
    classList: { _s: new Set(), add(c){this._s.add(c);}, remove(c){this._s.delete(c);}, toggle(c,v){v?this._s.add(c):this._s.delete(c);}, contains(c){return this._s.has(c);} },
    addEventListener() {},
    querySelector() { return null; },
    querySelectorAll() { return []; },
    insertAdjacentHTML() {},
    get innerHTML() { return this._html; },
    set innerHTML(v) {
      this._html = String(v);
      const re = /id="([A-Za-z0-9_-]+)"/g;
      let m;
      while ((m = re.exec(this._html)) !== null) {
        if (!domById[m[1]]) domById[m[1]] = makeEl(m[1]);
      }
    }
  };
  return el;
}
const domById = {
  app: makeEl('app'),
  modalBackdrop: makeEl('modalBackdrop'),
  modal: makeEl('modal'),
  toast: makeEl('toast'),
  nav: makeEl('nav')
};
const store = {};
global.window = { addEventListener() {}, scrollTo() {} };
global.location = { hash: '#/', reload() {} };
global.localStorage = {
  getItem(k){ return Object.prototype.hasOwnProperty.call(store, k) ? store[k] : ''; },
  setItem(k, v){ store[k] = String(v); },
  removeItem(k){ delete store[k]; }
};
global.sessionStorage = { getItem(){return '';}, setItem(){} };
global.prompt = () => '';
global.confirm = () => true;

// Deterministic fake clock + timer queue
let fakeNow = 1700000000000;
Date.now = () => fakeNow;
const timers = [];
let nextTimerId = 1;
global.setTimeout = (fn, ms) => {
  const id = nextTimerId++;
  timers.push({ id, fn, at: fakeNow + Math.max(0, Number(ms) || 0), active: true });
  return id;
};
global.clearTimeout = (id) => {
  const t = timers.find(x => x.id === id);
  if (t) t.active = false;
};
global.setInterval = () => 1;
global.advanceClock = (ms) => {
  const target = fakeNow + ms;
  while (true) {
    const due = timers.filter(t => t.active && t.at <= target).sort((a, b) => a.at - b.at || a.id - b.id);
    if (!due.length) break;
    const next = due[0];
    next.active = false;
    fakeNow = next.at;
    next.fn();
  }
  fakeNow = target;
};
global.tickMicrotasks = async () => {
  for (let i = 0; i < 6; i++) await new Promise(r => setImmediate(r));
};
global.jsonResp = (status, data) => ({
  status,
  ok: status >= 200 && status < 300,
  json: async () => data
});
global.document = {
  cookie: '',
  querySelector(sel) {
    const m = /^#([A-Za-z0-9_-]+)$/.exec(sel);
    if (m) return domById[m[1]] || null;
    return null;
  },
  querySelectorAll() { return []; },
  getElementById(id) { return domById[id] || null; }
};
"""
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as f:
            f.write(shim + "\n" + harness_js)
            script_path = f.name
        try:
            proc = subprocess.run(["node", script_path], capture_output=True, text=True, timeout=15)
            self.assertEqual(proc.returncode, 0, f"Node regression test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
            self.assertIn("NODE_REGRESSION_TESTS_OK", proc.stdout)
        finally:
            Path(script_path).unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main()
