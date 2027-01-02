"""Local admission policy and the exact native worker sandbox."""

import os
from pathlib import Path
from socketserver import UnixStreamServer
import subprocess
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from luna_local import (CODE, budget_ok, isolation_ok, local_endpoint_ok,
                        pressure_action, pressure_ok, sandbox_command)
from luna_protocol import MODEL
from luna_proxy import handler_for


class LocalPolicyTests(unittest.TestCase):
    def test_budget_and_host(self):
        limits = {"cpu.max": "200000 100000", "memory.high": str(4 << 30),
                  "memory.max": str(6 << 30), "memory.swap.max": str(1 << 30),
                  "pids.max": "384", "io.weight": "default 20"}
        for host, group, patch, ok in (
                ("roomhacker-server-100", "grepmesh-bench-luna-local.service", {}, True),
                ("server-88", "grepmesh-bench-luna-local.service", {}, False),
                ("server-44", "grepmesh-bench-luna-local.service", {}, False),
                ("runner", "production.service", {}, False),
                ("runner", "grepmesh-bench-luna-local.service", {"cpu.max": "max 100000"}, False),
                ("runner", "grepmesh-bench-luna-local.service", {"io.weight": "default 100"}, False),
                ("runner", "grepmesh-bench-luna-local.service", {"memory.high": "max"}, False)):
            with self.subTest(host=host, patch=patch):
                self.assertEqual(budget_ok(host, group, {**limits, **patch}), ok)

    def test_pressure_policy_table(self):
        rows = ((True, 1, 10, "continue"), (False, 1, 10, "retry"),
                (False, 10, 10, "abort"), (False, 11, 10, "abort"))
        for ok, now, deadline, expected in rows:
            with self.subTest(ok=ok, now=now):
                self.assertEqual(pressure_action(ok, now, deadline), expected)

    def test_isolation_policy_table(self):
        rows = (([False], ["lo"], "/home/bench", False, True),
                ([True], ["lo"], "/home/bench", False, False),
                ([False], ["lo", "eth0"], "/home/bench", False, False),
                ([False], ["lo"], "/root", False, False),
                ([False], ["lo"], "/home/bench", True, False))
        for hidden, interfaces, home, key, expected in rows:
            with self.subTest(hidden=hidden, interfaces=interfaces, home=home, key=key):
                self.assertEqual(isolation_ok(hidden, interfaces, home, key), expected)

    def test_pressure_and_endpoints(self):
        for line, ok in (
                ("full avg10=0.99 avg60=4.0", True),
                ("full avg10=1.00 avg60=0.0", False),
                ("some avg10=0.00", False),
                ("full avg10=nan", False),
                ("full avg10=broken", False)):
            self.assertEqual(pressure_ok(line), ok)
        for url, ok in (
                ("http://127.0.0.1:8080/v1/responses", True),
                ("http://localhost:8080/v1/responses", False),
                ("http://127.0.0.1@other.example/responses", False),
                ("http://127.0.0.1:8080/responses?key=s", False),
                ("https://example.test/v1/responses", True)):
            self.assertEqual(local_endpoint_ok(url), ok)


class LocalSandboxTest(unittest.TestCase):
    def test_private_host_paths_and_network_are_not_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("work", "report", "bins", "code", "private"):
                (root / name).mkdir()
            for name in CODE:
                if name.endswith(".py"):
                    (root / "code" / name).write_bytes(Path(__file__).with_name(name).read_bytes())
            (root / "bins/released-tool").write_text("public")
            for name in ("mail", "config", "production-index"):
                (root / "private" / name).write_text("host-only canary")
            host_paths = [str(path) for path in (root / "private").iterdir()]
            probe = (
                "import os, pathlib, sys\n"
                "assert pathlib.Path('/bins/released-tool').read_text() == 'public'\n"
                "assert not any(pathlib.Path(p).exists() for p in sys.argv[1:])\n"
                "assert not pathlib.Path('/etc/passwd').exists()\n"
                "assert not pathlib.Path('/run/user').exists()\n"
                "assert not pathlib.Path('/var/lib/grepmesh-mcp').exists()\n"
                "assert not pathlib.Path('/proc/1/root/var/lib/grepmesh-mcp').exists()\n"
                "assert os.environ['HOME'] == '/home/bench'\n"
                "assert 'LUNA_API_KEY' not in os.environ\n"
                "assert {line.split(':', 1)[0].strip() for line in "
                "pathlib.Path('/proc/net/dev').read_text().splitlines()[2:]} == {'lo'}\n"
                "sys.path.insert(0, '/bench')\n"
                "from luna_local import exchange, isolated\n"
                "from luna_protocol import MODEL\n"
                "isolated(sys.argv[1])\n"
                "exchange('/ready')\n"
                "assert exchange('/responses', {'model': MODEL, 'store': False}) == {'mock': True}\n"
                "pathlib.Path('/report/probe').write_text('isolated')\n"
            )
            bridge = root / "model.sock"
            handler = handler_for("unused", "host-only key", lambda: None)
            with patch("luna_proxy.relay", return_value=b'{"mock": true}') as relay:
                with UnixStreamServer(str(bridge), handler) as server:
                    thread = Thread(target=server.serve_forever)
                    thread.start()
                    try:
                        subprocess.run(sandbox_command(root / "code", root / "bins", root / "work",
                                                       root / "report", bridge, ["-c", probe, *host_paths]),
                                       env={**os.environ, "LUNA_API_KEY": "host-only canary"},
                                       check=True, timeout=15)
                    finally:
                        server.shutdown()
                        thread.join()
                self.assertEqual(relay.call_count, 1)
                self.assertIn(MODEL.encode(), relay.call_args.args[2])
            self.assertEqual((root / "report/probe").read_text(), "isolated")


if __name__ == "__main__":
    unittest.main()
