"""FIFO torrent lane, automatic busy-port retry and cancellation/restart recovery."""
import threading
import unittest
from unittest.mock import patch
from pathlib import Path
from test_resumable_downloads import app, _IsolatedEnvMixin


class TorrentLaneTests(_IsolatedEnvMixin, unittest.TestCase):
    def job(self, name):
        job = app.create_download({'source': 'magnet', 'source_id': name, 'title': name,
                                   'author': 'Test Author', 'format': 'mp3',
                                   'audio_url': 'magnet:?xt=urn:btih:' + 'a' * 40})
        app.update_download(job, progress_pct=73, size_bytes=12345)
        return job

    def test_fifo_waiting_state_and_automatic_handoff(self):
        jobs = [self.job(str(i)) for i in range(3)]
        entered = {j: threading.Event() for j in jobs}
        release = {j: threading.Event() for j in jobs}
        waiting = {j: threading.Event() for j in jobs}
        order, controls = [], []
        original_update = app.update_download
        def update(job, **fields):
            original_update(job, **fields)
            if fields.get('detail', '').startswith('Waiting for torrent slot'):
                waiting[job].set()
        def once(d, *args, **kwargs):
            order.append(d['id'])
            entered[d['id']].set()
            if not release[d['id']].wait(10):
                raise AssertionError('lane release barrier timed out')
        def torrent(d):
            app._aria2_download(d, d['audio_url'], app._dl_workspace(d['id']) / 'bt')
        with patch.object(app, 'update_download', side_effect=update), \
             patch.object(app, '_download_torrent', side_effect=torrent), \
             patch.object(app, '_aria2_download_once', side_effect=once):
            try:
                for idx, job in enumerate(jobs):
                    self.assertTrue(app.enqueue_download(job))
                    with app._dl_lock:
                        controls.append(app._dl_active[job])
                    if idx == 0:
                        self.assertTrue(entered[job].wait(5))
                    else:
                        self.assertTrue(waiting[job].wait(5))
                        row = app.get_download(job)
                        self.assertEqual(row['status'], 'queued')
                        self.assertEqual(row['progress_pct'], 73)
                        self.assertEqual(row['size_bytes'], 12345)
                        self.assertFalse(entered[job].is_set())
                self.assertFalse(app.enqueue_download(jobs[1]))
                release[jobs[0]].set()
                self.assertTrue(entered[jobs[1]].wait(5))
                self.assertFalse(entered[jobs[2]].is_set())
                release[jobs[1]].set()
                self.assertTrue(entered[jobs[2]].wait(5))
            finally:
                for event in release.values():
                    event.set()
                for ctrl in controls:
                    self.assertTrue(ctrl.done_event.wait(10))
        self.assertEqual(order, jobs)
        self.assertIsNone(app._torrent_lane_owner)
        self.assertEqual(app._torrent_lane_queue, [])

    def test_busy_port_waits_then_retries_without_manual_retry(self):
        job = self.job('port')
        calls, states = [], []
        def once(d, *args, **kwargs):
            calls.append(d['id'])
            if len(calls) == 1:
                raise app._aria2_failure(1, ['Exception: errorCode=1 Address already in use'])
        original_update = app.update_download
        def update(job, **fields):
            states.append(fields)
            original_update(job, **fields)
        with patch.object(app, '_aria2_download_once', side_effect=once), \
             patch.object(app, '_TORRENT_PORT_RETRY_DELAY', 0), \
             patch.object(app, 'update_download', side_effect=update):
            app._aria2_download(app.get_download(job), 'magnet:?xt=test', Path('unused'))
        self.assertEqual(calls, [job, job])
        self.assertTrue(any(s.get('status') == 'queued' and 'Waiting for torrent port' in s.get('detail', '') for s in states))
        self.assertFalse(any(s.get('status') == 'failed' for s in states))
        self.assertEqual(app.get_download(job)['progress_pct'], 73)
        self.assertIsNone(app._torrent_lane_owner)

    def test_real_failure_is_not_retried_and_releases_lane(self):
        job = self.job('bad torrent')
        error = app._aria2_failure(25)
        with patch.object(app, '_aria2_download_once', side_effect=error) as once:
            with self.assertRaises(app.DownloadFailure) as caught:
                app._aria2_download(app.get_download(job), 'bad.torrent', Path('unused'))
            self.assertEqual(caught.exception.code, 'torrent_invalid')
            self.assertEqual(once.call_count, 1)
        self.assertIsNone(app._torrent_lane_owner)

    def test_cancel_waiter_removes_ticket_without_starting_transfer(self):
        first, second = self.job('active'), self.job('cancel waiter')
        entered, release, waiting = threading.Event(), threading.Event(), threading.Event()
        original_update = app.update_download
        calls = []
        first_ctrl = None
        def update(job, **fields):
            original_update(job, **fields)
            if job == second and fields.get('detail', '').startswith('Waiting for torrent slot'):
                waiting.set()
        def once(d, *args, **kwargs):
            calls.append(d['id'])
            entered.set()
            self.assertTrue(release.wait(10))
        def torrent(d):
            app._aria2_download(d, d['audio_url'], app._dl_workspace(d['id']) / 'bt')
        with patch.object(app, 'update_download', side_effect=update), \
             patch.object(app, '_download_torrent', side_effect=torrent), \
             patch.object(app, '_aria2_download_once', side_effect=once):
            try:
                app.enqueue_download(first)
                self.assertTrue(entered.wait(5))
                with app._dl_lock:
                    first_ctrl = app._dl_active[first]
                app.enqueue_download(second)
                self.assertTrue(waiting.wait(5))
                app.delete_download(second)
                self.assertIsNone(app.get_download(second))
                self.assertEqual(calls, [first])
                self.assertEqual(app._torrent_lane_queue, [])
            finally:
                release.set()
                if first_ctrl is not None:
                    self.assertTrue(first_ctrl.done_event.wait(10))
        self.assertIsNone(app._torrent_lane_owner)

    def test_ipv6_warning_does_not_mask_real_timeout(self):
        lines = ['[ERROR] IPv6 BitTorrent: failed to bind TCP port 6884',
                 'Exception: errorCode=1 Failed to bind a socket, cause: Name or service not known',
                 'Exception: errorCode=2 Timeout.']
        self.assertEqual(app._aria2_failure(2, lines).code, 'torrent_timeout')
        self.assertNotEqual(app._aria2_failure(1, lines[:2]).code, 'torrent_port')
        cmd = app._aria2_build_cmd('test', Path('unused'))
        self.assertIn('--disable-ipv6=true', cmd)

    def test_real_busy_port_is_retried_after_external_listener_closes(self):
        import hashlib
        import socket
        import shutil
        from test_resumable_downloads import _bencode
        if not shutil.which('aria2c'):
            self.skipTest('aria2c required')
        job = self.job('real port contention')
        payload = b'local torrent fixture' * 4096
        root = self.root / 'real-port'
        root.mkdir()
        torrent = root / 'fixture.torrent'
        torrent.write_bytes(_bencode({'info': {'name': 'fixture.mp3', 'length': len(payload),
                                               'piece length': len(payload),
                                               'pieces': hashlib.sha1(payload).digest(), 'private': 1}}))
        dest = root / 'payload'
        dest.mkdir()
        (dest / 'fixture.mp3').write_bytes(payload[:128])
        listener = socket.socket()
        listener.bind(('0.0.0.0', 0))
        listener.listen()
        port = listener.getsockname()[1]
        waiting, done = threading.Event(), threading.Event()
        errors = []
        original_update = app.update_download
        def update(job, **fields):
            original_update(job, **fields)
            if fields.get('detail', '').startswith('Waiting for torrent port'):
                waiting.set()
        def run():
            try:
                app._aria2_download(app.get_download(job), str(torrent), dest,
                                    extra_args=['--listen-port=' + str(port), '--enable-dht=false', '--enable-dht6=false'])
            except Exception as exc:
                errors.append(exc)
            finally:
                done.set()
        with patch.object(app, 'update_download', side_effect=update), \
             patch.object(app, '_TORRENT_PORT_RETRY_DELAY', .25), \
             patch.object(app, '_TORRENT_STALL_TIMEOUT', 5):
            thread = threading.Thread(target=run)
            thread.start()
            try:
                self.assertTrue(waiting.wait(10), repr([(str(e), getattr(e, 'diagnostic', '')) for e in errors]))
                self.assertEqual(app.get_download(job)['status'], 'queued')
                # Retained payload can be checked and reused on the successful attempt.
                (dest / 'fixture.mp3').write_bytes(payload)
                listener.close()
                self.assertTrue(done.wait(15), repr(errors))
            finally:
                listener.close()
                thread.join(timeout=20)
        self.assertFalse(errors, repr(errors))
        self.assertEqual(hashlib.sha256((dest / 'fixture.mp3').read_bytes()).digest(), hashlib.sha256(payload).digest())
        self.assertIsNone(app._torrent_lane_owner)

    def test_startup_recovers_only_port_failures(self):
        port, bad = self.job('old port error'), self.job('invalid torrent')
        app.update_download(port, status='failed', error_code='torrent_port')
        app.update_download(bad, status='failed', error_code='torrent_invalid')
        app.init_db()
        self.assertEqual(app.get_download(port)['status'], 'queued')
        self.assertEqual(app.get_download(port)['progress_pct'], 73)
        self.assertEqual(app.get_download(bad)['status'], 'failed')


if __name__ == '__main__':
    unittest.main()
