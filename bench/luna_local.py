"""Run Luna in a pre-budgeted local unit and a private sandbox."""

import argparse
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import socket
from socketserver import UnixStreamServer
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic, sleep
from types import SimpleNamespace
from urllib.parse import urlsplit

from luna_protocol import TRIAL_SECONDS
from luna_proxy import endpoint_ok, handler_for, probe
from run_luna import REPLY_BYTES, render, run

CONTROLS = ("cpu.max", "memory.high", "memory.max", "memory.swap.max", "pids.max", "io.weight")
CODE = ("luna_local.py", "run_luna.py", "luna_tools.py", "luna_proxy.py", "luna_protocol.py",
        "run_machine.py", "machine_report.py", "generate_corpus.py", "scoring.py",
        "corpus.jsonl", "questions.jsonl")
PRESSURE_WAIT = 60
SOCKET = "/model.sock"


class PressureHigh(OSError):
    pass


def budget_ok(host, cgroup, limits):
    try:
        quota, period = map(int, limits["cpu.max"].split())
    except (ValueError, KeyError):
        return False
    return (not any(name in host for name in ("server-88", "server-44"))
            and Path(cgroup).name.startswith("grepmesh-bench-luna-")
            and 0 < quota <= 2 * period
            and all(limits.get(k) == v for k, v in zip(CONTROLS[1:],
                    (str(4 << 30), str(6 << 30), str(1 << 30), "384", "default 20"))))


def local_endpoint_ok(url):
    if endpoint_ok(url):
        return True
    # Cleartext may only target an explicitly selected numeric loopback proxy.
    return (url.startswith("http://") and endpoint_ok("https://" + url[7:])
            and urlsplit(url).netloc.split(":")[0] == "127.0.0.1")


def pressure_ok(text):
    try:
        value = next(field.removeprefix("avg10=") for line in text.splitlines()
                     if line.startswith("full ") for field in line.split() if field.startswith("avg10="))
        return 0 <= float(value) < 1
    except (ValueError, StopIteration):
        return False


def sandbox_command(code, bins, work, report, relay, args):
    bridge = [] if relay is None else ["--ro-bind", str(relay), SOCKET]
    return ["bwrap", "--unshare-all", "--die-with-parent", "--clearenv",
            "--setenv", "PATH", "/usr/bin:/bin", "--setenv", "HOME", "/home/bench",
            "--setenv", "LANG", "C.UTF-8", "--dir", "/home/bench",
            "--ro-bind", "/usr/bin", "/usr/bin", "--ro-bind", "/usr/lib", "/usr/lib",
            "--ro-bind-try", "/usr/lib64", "/usr/lib64",
            "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib",
            "--symlink", "usr/lib64", "/lib64", "--proc", "/proc", "--dev", "/dev",
            "--tmpfs", "/tmp", "--ro-bind", str(code), "/bench",
            "--ro-bind", str(bins), "/bins", "--bind", str(work), "/work",
            "--bind", str(report), "/report", *bridge,
            "--chdir", "/work", "/usr/bin/python3", "-EsB", *args]


class ModelConnection(HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(SOCKET)


def exchange(path, payload=None):
    conn = ModelConnection("localhost", timeout=TRIAL_SECONDS)
    try:
        if payload is None:
            conn.request("GET", path)
            if conn.getresponse().status != 204:
                raise OSError("Local I/O pressure gate did not open")
            return None
        conn.request("POST", path, json.dumps(payload).encode(),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        raw = reply.read(REPLY_BYTES + 1)
        if reply.status != 200 or len(raw) > REPLY_BYTES:
            raise OSError("Local Luna relay failed")
        return json.loads(raw)
    finally:
        conn.close()


def pressure_action(is_ok, now, deadline):
    if is_ok:
        return "continue"
    return "abort" if now >= deadline else "retry"


def wait_for_io():
    deadline = monotonic() + PRESSURE_WAIT
    while True:
        action = pressure_action(pressure_ok(Path("/proc/pressure/io").read_text()), monotonic(), deadline)
        if action == "continue":
            return
        if action == "abort":
            raise PressureHigh("Host disk pressure: full avg10 still >=1% (or unavailable).")
        sleep(2)


def isolation_ok(hidden_exists, interfaces, home, key_present):
    return (not any(hidden_exists) and set(interfaces) == {"lo"}
            and home == "/home/bench" and not key_present)


def isolated(home):
    # Check the namespace before admitting a model call and again in the worker.
    hidden = (home, "/etc/passwd", "/run/user", "/var/lib/grepmesh-mcp",
              "/proc/1/root/var/lib/grepmesh-mcp", "/sys/fs/cgroup")
    interfaces = Path("/proc/net/dev").read_text().splitlines()[2:]
    if not isolation_ok([Path(p).exists() for p in hidden],
                        [line.split(":")[0].strip() for line in interfaces],
                        os.environ.get("HOME"), "LUNA_API_KEY" in os.environ):
        raise SystemExit("Local sandbox isolation check failed")


def worker(action, home, limits=""):
    isolated(home)
    if action == "--check":
        return 0
    opts = SimpleNamespace(work=Path("/work/native"), out=Path("/report"), bins=Path("/bins"))
    try:
        return run(opts, json.loads(limits), lambda payload: exchange("/responses", payload),
                   lambda: exchange("/ready"), local=True)
    finally:
        if (opts.out / "plan.json").exists() and not (opts.out / "table.md").exists():
            render(opts.out)


def launch(opt):
    group = Path("/proc/self/cgroup").read_text().strip().removeprefix("0::/")
    cgroup = Path("/sys/fs/cgroup") / group
    try:
        limits = {name: (cgroup / name).read_text().strip() for name in CONTROLS}
    except OSError:
        limits = {}
    if not budget_ok(socket.gethostname(), group, limits):
        raise SystemExit("Local Luna requires its reviewed cgroup limits; server-88/44 are excluded.")
    wait_for_io()
    key = opt.key_file.read_text().strip() if opt.key_file else ""
    bins, out = opt.bins.resolve(strict=True), opt.out.resolve()
    out.mkdir(mode=0o700)
    with TemporaryDirectory(prefix="luna-") as tmp:
        root = Path(tmp)
        code, work = root / "bench", root / "work"
        code.mkdir()
        work.mkdir()
        for name in CODE:
            (code / name).write_bytes(Path(__file__).with_name(name).read_bytes())
        bridge = root / "model.sock"
        home = str(Path.home())
        sandbox = ["/bench/luna_local.py", "--worker"]
        check = sandbox_command(code, bins, work, out, None, [*sandbox, "--check", home])
        subprocess.run(check, check=True, stdin=subprocess.DEVNULL, timeout=15)
        wait_for_io()
        if not probe(opt.responses_url, key):
            raise SystemExit("Existing proxy did not return Luna's model identity and usage.")
        cmd = sandbox_command(code, bins, work, out, bridge,
                              [*sandbox, "--measure", home, json.dumps(limits)])
        # Single-threaded server: at most one outstanding upstream model request.
        with UnixStreamServer(str(bridge), handler_for(opt.responses_url, key, wait_for_io)) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                return subprocess.run(cmd, stdin=subprocess.DEVNULL, check=False).returncode
            finally:
                server.shutdown()
                thread.join()


def main():
    if sys.argv[1:2] == ["--worker"]:
        return worker(*sys.argv[2:])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="new directory for public receipts")
    parser.add_argument("--bins", type=Path, required=True, help="dedicated pinned binary tree")
    parser.add_argument("--responses-url", required=True, help="existing authorized proxy endpoint")
    parser.add_argument("--key-file", type=Path, help="optional existing bearer credential file")
    opt = parser.parse_args()
    if not local_endpoint_ok(opt.responses_url):
        parser.error("use an HTTPS /responses endpoint or explicit 127.0.0.1 HTTP /responses")
    try:
        return launch(opt)
    except PressureHigh as exc:
        parser.exit(1, f"{exc}\n")
    except OSError:
        parser.exit(1, "Local preflight failed (check input and output paths and namespace support).\n")
    except subprocess.SubprocessError:
        parser.exit(1, "Local sandbox isolation preflight failed.\n")


if __name__ == "__main__":
    raise SystemExit(main())
