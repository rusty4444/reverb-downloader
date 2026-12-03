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
        self.assertEqual(info.get("capabilities"), {"progressive_search": True})

        st_unauth, _, _ = self._req("/api/client/info")
        self.assertEqual(st_unauth, 401)

        key = app.create_access_key("Yarn")["key"]
        st_cli, cli_info, _ = self._req("/api/client/info", headers={"Authorization": f"Bearer {key}"})
        self.assertEqual(st_cli, 200)
        self.assertEqual(cli_info.get("capabilities"), {"progressive_search": True})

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


if __name__ == "__main__":
    unittest.main()
