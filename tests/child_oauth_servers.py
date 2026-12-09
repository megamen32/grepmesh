#!/usr/bin/env python3
"""Supervise two disposable GrepMesh children; never mint or print credentials."""
import argparse
import json
import os
import pathlib
import signal
import subprocess
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--manifest", required=True)
parser.add_argument("--binary", required=True)
parser.add_argument("--port-a", type=int, default=29419)
parser.add_argument("--port-b", type=int, default=29420)
args = parser.parse_args()
manifest_path = pathlib.Path(args.manifest).resolve(strict=True)
manifest = json.loads(manifest_path.read_text())
base = manifest_path.parent
assert base.stat().st_mode & 0o077 == 0
assert args.port_a != args.port_b and 1024 <= args.port_a <= 65535 and 1024 <= args.port_b <= 65535
binary = str(pathlib.Path(args.binary).resolve(strict=True))
processes = []
logs = []
stop = False

def interrupt(_signal, _frame):
    global stop
    stop = True

signal.signal(signal.SIGTERM, interrupt)
signal.signal(signal.SIGINT, interrupt)
try:
    for child, port in [("a", args.port_a), ("b", args.port_b)]:
        work = base / ("grepmesh-child-" + child)
        work.mkdir(mode=0o700, exist_ok=True)
        roots = {}
        for suffix in ("a", "b"):
            path = work / ("root-" + suffix)
            path.mkdir(mode=0o700, exist_ok=True)
            (path / "fixture.txt").write_text(f"harmless-child-{child}-root-{suffix}-search-marker\n")
            roots["fixture-root-" + suffix] = [str(path)]
        config = work / "config.json"
        config.write_text(json.dumps({"host_id": "fixture-" + child, "bind": f"127.0.0.1:{port}",
            "root": str(work / "root-a"), "roots": roots, "index_enabled": False,
            "search_job_store_root": str(work)}))
        config.chmod(0o600)
        env = os.environ.copy()
        env.pop("GREPMESH_FULL_ACCESS_KEY", None)
        env.pop("GREPMESH_OWNER_PEERS", None)
        # Two children share a two-CPU scope; host CPU count is not their budget.
        env["TOKIO_WORKER_THREADS"] = "2"
        for key in ("GREPMESH_MCP_OAUTH_ISSUER", "GREPMESH_MCP_OAUTH_INTROSPECTION_URL",
                    "GREPMESH_MCP_OAUTH_CA_FILE", "GREPMESH_MCP_OAUTH_ALLOWED_CLIENT_IDS"):
            env[key] = manifest[key]
        for key, value in manifest["children"][child].items():
            env[key] = value
        fd = os.open(work / "server.log", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        log = os.fdopen(fd, "wb", buffering=0)
        logs.append(log)
        processes.append(subprocess.Popen([binary, "--config", str(config)], env=env, stdout=log, stderr=log))
    deadline = time.monotonic() + 30
    pending = {args.port_a, args.port_b}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    while pending and not stop:
        if any(process.poll() is not None for process in processes):
            raise RuntimeError("isolated child exited before readiness")
        for port in tuple(pending):
            request = urllib.request.Request(f"http://127.0.0.1:{port}/mcp/child", data=b"{}",
                                             headers={"Content-Type": "application/json"})
            try:
                opener.open(request, timeout=0.5).close()
            except urllib.error.HTTPError as error:
                if error.code == 401:
                    pending.remove(port)
            except OSError:
                pass
        if pending and time.monotonic() >= deadline:
            raise RuntimeError("isolated children did not become ready")
        if pending:
            time.sleep(0.1)
    if stop:
        raise RuntimeError("supervisor stopped before readiness")
    if any(process.poll() is not None for process in processes):
        raise RuntimeError("isolated child exited before readiness")
    print(f"READY child-a=127.0.0.1:{args.port_a}/mcp/child child-b=127.0.0.1:{args.port_b}/mcp/child", flush=True)
    while not stop:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"isolated child exited with status {process.returncode}")
        time.sleep(0.5)
finally:
    for process in processes:
        process.terminate()
    for process in processes:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    for log in logs:
        log.close()
