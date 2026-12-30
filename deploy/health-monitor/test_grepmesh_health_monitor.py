"""Boundary: one monitor run against a real local notification endpoint."""
import contextlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest import mock

import grepmesh_health_monitor as monitor

MAC = 'mac-mini: GrepMesh service unavailable via meshd'


def refusal(body):
    """Why Notice Place answers 401 or 400 to this token's event, or None."""
    if body.get('action') == 'resolve':
        return None if body.get('dedup_key') else (400, 'dedup_key is required')
    if body.get('kind') != 'incident':
        return 400, 'unsupported kind'
    if body.get('severity') not in ('info', 'important'):
        return 401, 'token is not allowed for this severity'
    return None


class MonitorRun(unittest.TestCase):
    def setUp(self):
        self.events, self.status = [], 200
        case = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                refused = refusal(body)
                case.events.append((body.get('action') or body['kind'], self.headers['Authorization'], self.headers['Idempotency-Key']))
                self.send_response(refused[0] if refused else case.status)
                self.end_headers()
                if refused:
                    self.wfile.write(json.dumps({'detail': refused[1]}).encode())

            def log_message(self, *args):
                pass

        server = HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        # The deployed env file quotes its values, as systemd and shells allow.
        (root / 'env').write_text('NOTIFY_CENTER_TOKEN="secret"\n'
                                  f'NOTIFY_CENTER_EVENT_URL="http://127.0.0.1:{server.server_port}/v1/events"\n')
        self.pauses = root / 'pauses.json'
        for name, value in (('STATE_PATH', root / 'state.json'), ('ENV_PATHS', (str(root / 'env'),)),
                            ('PAUSES_PATH', self.pauses)):
            patch = mock.patch.object(monitor, name, value, create=True)
            patch.start()
            self.addCleanup(patch.stop)

    def run_monitor(self, peers=None, now=1000):
        with mock.patch.multiple(monitor, check_unit=lambda: None, check_peers=lambda: peers,
                                 check_console=lambda: None, check_nginx_aborts=lambda: (None, 0)), \
                mock.patch.object(monitor.time, 'time', lambda: now), \
                contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            self.code = monitor.main()
        self.errors = err.getvalue()
        return out.getvalue()

    def kinds(self):
        return [event[0] for event in self.events]

    def test_quoted_settings_deliver_one_incident_and_one_recovery(self):
        for peers in ([MAC], [MAC], [MAC, 'server-44: HTTP 500'], None, None):
            self.run_monitor(peers)
        self.assertEqual(self.kinds(), ['incident', 'resolve'])
        self.assertEqual(self.events[0][1], 'Bearer secret')

    def test_recovery_closes_the_same_incident(self):
        bad, good = (monitor.notice(kind, 'title', 'detail', {}) for kind in ('bad', 'good'))
        for field in ('project', 'recipient', 'dedup_key'):
            self.assertEqual(bad[field], good[field])
        # health.* incidents wait for a source check, which this monitor has not.
        self.assertFalse(bad['event_type'].startswith('health.'))

    def test_a_refusal_names_its_reason(self):
        with mock.patch.object(monitor, 'SEVERITY', 'critical', create=True):
            self.run_monitor([MAC])
        self.assertIn('401', self.errors)
        self.assertIn('not allowed for this severity', self.errors)

    def test_undelivered_incident_is_retried_with_the_same_key(self):
        self.status = 503
        self.run_monitor([MAC], now=1000)
        self.status = 200
        self.run_monitor([MAC], now=1300)
        self.run_monitor([MAC], now=1600)
        self.assertEqual(self.kinds(), ['incident', 'incident'])
        self.assertEqual(self.events[0][2], self.events[1][2])

    def test_recovery_is_silent_when_the_incident_never_arrived(self):
        self.status = 503
        self.run_monitor([MAC])
        self.status = 200
        self.run_monitor(None)
        self.assertEqual(self.kinds(), ['incident'])

    def test_paused_host_is_silent_until_the_pause_expires(self):
        self.pauses.write_text(json.dumps({'mac-mini': {'until': '1970-01-01T01:00:00+00:00', 'reason': 'repair'}}))
        out = self.run_monitor([MAC], now=1000)
        self.assertEqual((self.kinds(), self.code), ([], 0))
        self.assertIn('mac-mini', out)
        self.run_monitor([MAC], now=3601)
        self.assertEqual(self.kinds(), ['incident'])

    def test_pause_does_not_hide_other_hosts(self):
        self.pauses.write_text(json.dumps({'mac-mini': {'until': '2100-01-01T00:00:00+00:00'}}))
        self.run_monitor([MAC, 'server-44: HTTP 500'])
        self.assertEqual(self.kinds(), ['incident'])

    def test_broken_pause_file_pauses_nothing(self):
        self.pauses.write_text('{"mac-mini": {"until": "soon"}}')
        self.run_monitor([MAC])
        self.assertEqual(self.kinds(), ['incident'])


if __name__ == '__main__':
    unittest.main()
