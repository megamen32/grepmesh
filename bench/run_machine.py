#!/usr/bin/env python3
"""Hosted-only end-to-end harness for the frozen v1 corpus."""

import argparse
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import random
import secrets
import selectors
import shlex
import signal
import socket
import subprocess as sp
from threading import Event, Thread
from time import monotonic, sleep
from urllib.request import build_opener, ProxyHandler, Request

from generate_corpus import decode_rows, generated_files
from machine_report import (ARMS, PHASES, fixture_id, job_state, markdown, mcp_value,
                            parity, ratio, reach, readiness, score, sd_paths)


HERE = Path(__file__).resolve().parent
LIMIT = 100
REPEATS = 3
IDLE_SECONDS = 10
DEADLINE = 120
POLL_SECONDS = 0.1
SAMPLE_SECONDS = 0.02
HTTP = build_opener(ProxyHandler({}))
STATE_ERRORS = (ValueError, KeyError, TypeError, OSError, StopIteration, sp.SubprocessError)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def append(path, value):
    with path.open("a") as out:
        out.write(json.dumps(value, separators=(",", ":")) + "\n")


def unit_allowed(environment, hostname, cgroup, limits):
    dirname = Path('/sys/fs/cgroup') / cgroup
    try:
        quota, period = map(int, limits['cpu.max'].split())
    except (ValueError, KeyError):
        return False
    return (environment == 'github-hosted'
            and not any(word in hostname for word in ('server-100', 'server-88', 'server-44'))
            and dirname.name.startswith('grepmesh-bench-')
            and quota <= 2 * period and limits.get('memory.high') == str(4 << 30)
            and limits.get('memory.max') == str(6 << 30)
            and limits.get('memory.swap.max') == str(1 << 30)
            and limits.get('pids.max') == '384')


def call_plan(arm, repeat, offset):
    labels = {'rg': ('rg',), 'spacedrive': ('spacedrive',), 'files': ('files',),
              'combined': ('combined', 'files-control', 'sd-oracle')}[arm]
    if arm == 'combined' and (repeat + offset) % 2 == 0:
        labels = (labels[1], labels[0], labels[2])
    return labels


def unit():
    cgroup = Path("/proc/self/cgroup").read_text().strip().removeprefix("0::/")
    dirname = Path("/sys/fs/cgroup") / cgroup
    limits = {name: (dirname / name).read_text().strip() for name in
              ("cpu.max", "memory.high", "memory.max", "memory.swap.max", "pids.max", "io.weight")}
    if not unit_allowed(os.environ.get("RUNNER_ENVIRONMENT"), socket.gethostname(), cgroup, limits):
        raise SystemExit(f"Unsafe host or unexpected benchmark cgroup limits: {limits}")
    return dirname, limits


def cmd(args, *, env=None, data=None, codes=(0,), timeout=15):
    result = sp.run(args, input=data, capture_output=True, env=env, timeout=timeout)
    if result.returncode not in codes:
        raise ValueError(f"{args[0]} exited {result.returncode}: "
                         f"{result.stderr.decode(errors='replace')[-2000:]}")
    return result.stdout


def drop_cache():
    # Only called after unit() validates a fresh hosted machine and its limits.
    sp.run(["sudo", "-n", "sh", "-ec", "sync; echo 3 > /proc/sys/vm/drop_caches"],
           check=True, timeout=30)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def rpc(address, key, name, args):
    request = Request(f"http://127.0.0.1:{address}/mcp",
                      json.dumps(message(1, "tools/call", {"name": name, "arguments": args})).encode(),
                      {"Content-Type": "application/json", "Accept": "application/json",
                       "Authorization": f"Bearer {key}"})
    with HTTP.open(request, timeout=12) as res:
        return mcp_value(json.load(res))


def message(id_, method, params):
    msg = {"jsonrpc": "2.0", "method": method, "params": params}
    if id_ is not None:
        msg["id"] = id_
    return msg


def sd_request(query):
    return message(2, "tools/call", {"name": "search.files", "arguments": {"input": {
        "query": query, "scope": "Library", "mode": "Normal", "filters": {},
        "sort": {"field": "Relevance", "direction": "Desc"},
        "pagination": {"limit": LIMIT, "offset": 0},
    }}})


def direct_sd(args, env, query):
    requests = [
        message(1, "initialize", {"protocolVersion": "2024-11-05", "capabilities": {},
                                  "clientInfo": {"name": "benchmark", "version": "1"}}),
        message(None, "notifications/initialized", {}),
        sd_request(query),
    ]
    # Keep stdin open until the matching replies: closing it early may shut
    # down the request loop before concurrent operations flush their replies.
    with sp.Popen([*args, "mcp"], env=env, stdin=sp.PIPE, stdout=sp.PIPE,
                  stderr=sp.DEVNULL, text=True, start_new_session=True) as child:
        try:
            # Use a single raw buffered-by-us reader (selectors and
            # TextIOWrapper read-ahead would otherwise disagree on readiness).
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                pending = b""
                end = monotonic() + 10
                for request in requests:
                    child.stdin.write(json.dumps(request) + "\n")
                    child.stdin.flush()
                    if "id" not in request:
                        continue
                    while True:
                        if b"\n" not in pending:
                            if not selector.select(max(0, end - monotonic())):
                                raise TimeoutError("direct sd MCP")
                            chunk = os.read(child.stdout.fileno(), 65536)
                            if not chunk or len(pending) + len(chunk) > 4 << 20:
                                raise ValueError("direct sd MCP exited or exceeded 4 MiB")
                            pending += chunk
                            continue
                        line, pending = pending.split(b"\n", 1)
                        reply = json.loads(line)
                        if reply.get("id") == request["id"]:
                            if "error" in reply:
                                raise ValueError(str(reply["error"]))
                            break
                return mcp_value(reply)
        finally:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def instance_env(directory, grepmesh, token):
    home = directory / "home"
    home.mkdir()
    return {"HOME": str(home), "PATH": f"{grepmesh}:/usr/bin:/bin",
            "XDG_DATA_HOME": str(home / ".local/share"), "XDG_RUNTIME_DIR": str(home),
            "LANG": "C.UTF-8", "GREPMESH_OWNER_KEY": token, "RUST_LOG": "warn",
            "LD_LIBRARY_PATH": str(grepmesh / "lib"), "RAYON_NUM_THREADS": "1"}


def wait_for(probe, accept):
    end = monotonic() + DEADLINE
    last = None
    while monotonic() < end:
        try:
            last = probe()
        except STATE_ERRORS as exc:
            last = str(exc)
        else:
            if accept(last):
                return last
        sleep(POLL_SECONDS)
    raise RuntimeError(f"Readiness timed out: {last}")


@contextmanager
def process(args, env, log):
    with log.open("wb") as out:
        proc = sp.Popen(args, env=env, cwd=log.parent, stdin=sp.DEVNULL,
                        stdout=out, stderr=sp.STDOUT, start_new_session=True)
    try:
        yield proc.pid
    finally:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=3)
        except ProcessLookupError:
            pass
        except sp.TimeoutExpired:
            pass
        finally:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait(timeout=5)


@contextmanager
def wire_peer(backend):
    """Record only completed Birch MCP requests on this arm's loopback proxy."""
    exchanges = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            headers = {key: value for key, value in self.headers.items()
                       if key.lower() not in {"host", "connection", "transfer-encoding"}}
            start = monotonic()
            conn = http.client.HTTPConnection("127.0.0.1", backend, timeout=10)
            try:
                conn.request("POST", self.path, data, headers)
                reply = conn.getresponse()
                body = reply.read()
                exchanges.append({"ms": (monotonic() - start) * 1000, "http": reply.status})
                self.send_response(reply.status)
                self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            finally:
                conn.close()

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, exchanges
        finally:
            server.shutdown()
            thread.join()


def proc_usage(text):
    fields = text.rsplit(") ", 1)[1].split()
    return int(fields[2]), sum(map(int, fields[11:15])), int(fields[21])


def usage(cgroup, groups):
    cpu, rss = 0, 0
    for pid in (cgroup / "cgroup.procs").read_text().split():
        try:
            group, ticks, pages = proc_usage(Path(f"/proc/{pid}/stat").read_text())
        except (FileNotFoundError, ProcessLookupError):
            continue
        if group in groups:
            cpu += ticks
            rss += pages
    return cpu / os.sysconf("SC_CLK_TCK"), rss * os.sysconf("SC_PAGE_SIZE") / (1 << 20)


@contextmanager
def samples(cgroup, groups):
    series = []
    done = Event()

    def sample():
        while not done.is_set():
            series.append(usage(cgroup, groups))
            done.wait(SAMPLE_SECONDS)

    thread = Thread(target=sample)
    thread.start()
    try:
        yield series
    finally:
        done.set()
        thread.join()
        series.append(usage(cgroup, groups))


def gm_config(root, home, host, address):
    return {"host_id": host, "bind": f"127.0.0.1:{address}", "root": str(root),
            "index_path": str(home / "db" / "index.sqlite"),
            "search_job_store_root": str(home), "ocr": {"enabled": False},
            "stt": {"enabled": False},
            "limits": {"max_results": LIMIT, "max_response_bytes": 1 << 20,
                       "full_rebuild_min_free_percent": 0}}


def start_gm(stack, groups, grepmesh, artifact, home, root, name, address, env, token):
    cfg = gm_config(root, home, name, address)
    (home / "db").mkdir()
    config_file = home / "config.json"
    write_json(config_file, cfg)
    write_json(artifact / f"{name}-config.json", cfg)
    group = stack.enter_context(process([grepmesh / "grepmesh-mcp", "--config", config_file],
                                        env, artifact / f"{name}.log"))
    groups.add(group)
    return wait_for(lambda: rpc(address, token, "search_status", {"hosts": [name]})["local"],
                    readiness)


def start_sd(stack, groups, binary, env, home, artifact, root):
    data = home / "sd-data"
    args = [str(binary / "sd-linux-x86_64"), "--data-dir", str(data)]
    wrapper = home / "sd-adapter"
    wrapper.write_text("#!/bin/sh\nexec " + shlex.join(args) + ' "$@"\n')
    wrapper.chmod(0o700)
    cli = [*args, "--format", "json"]
    groups.add(stack.enter_context(process([*args, "start", "--foreground", "--no-default-sources"],
                                         env, artifact / "spacedrive.log")))
    wait_for(lambda: json.loads(cmd([*cli, "library", "list"], env=env)), lambda v: isinstance(v, list))
    cmd([*cli, "library", "create", "Benchmark"], env=env)
    cmd([*cli, "library", "switch", "--name", "Benchmark"], env=env)
    tracked = json.loads(cmd([*cli, "sources", "track", "--in-library", root], env=env))
    if not tracked.get("job_id"):
        raise ValueError(f"fresh Spacedrive source has no indexing job: {tracked}")
    job = wait_for(lambda: json.loads(cmd([*cli, "job", "info", tracked["job_id"]], env=env)),
                   lambda v: job_state(v) in {"completed", "failed", "cancelled"})
    if job_state(job) != "completed":
        raise RuntimeError(f"Spacedrive indexing failed: {job}")
    write_json(artifact / "spacedrive-setup.json",
               {"track": tracked, "index_job": job, "start": ["--foreground", "--no-default-sources"],
                "source": "cove", "library": "Benchmark", "store": "in-library",
                "sources": json.loads(cmd([*cli, "sources", "list"], env=env))})
    return args, cli, wrapper, data


def filesystem_bytes(directory):
    return sum(path.stat().st_size for path in directory.rglob("*")
               if path.is_file() and not path.is_symlink()
               and not {"logs", "job_logs"}.intersection(path.relative_to(directory).parts))


@dataclass
class Reply:
    hits: list
    diagnostics: dict
    incomplete: bool


def ripgrep_hits(names, contents):
    hits = list(dict.fromkeys(names.decode().split("\x00")[:-1]
                              + contents.decode().split("\x00")[:-1]))
    return Reply([("all", path) for path in hits[:LIMIT]], {}, len(hits) > LIMIT)


def rg_search(rg, corpus, query):
    roots = [corpus / part for part in ("alder", "birch", "cove")]
    match = ["--fixed-strings", "--ignore-case", "--color", "never", "-e", query]
    manifest = cmd([rg, "--no-config", "--files", "--null", "--sort", "path", *roots])
    prefix = os.fsencode(corpus) + b"/"
    relative = b"\x00".join(path.removeprefix(prefix) for path in manifest.split(b"\x00"))
    matches = cmd([rg, "--no-config", "--null-data", *match, "-"], data=relative, codes=(0, 1))
    names = b"".join(prefix + path + b"\x00" for path in matches.split(b"\x00")[:-1])
    contents = cmd([rg, "--no-config", "--files-with-matches", "--null", "--sort", "path",
                    *match, *roots], codes=(0, 1))
    return ripgrep_hits(names, contents)


def sd_search(output):
    return Reply([("cove", path) for path in sd_paths(output)],
                 {key: output.get(key) for key in ("total_found", "pagination", "total_is_exact")},
                 output.get("total_is_exact") is False or output["pagination"]["has_next"])


def gm_search(output):
    hits = [(hit["locator"]["source_host"] if hit["source"] == "files" else "cove",
             hit["locator"]["path"]) for hit in output["hits"]]
    return Reply(hits, output["source_status"], output["partial"] or output["truncated"])


def measure(call, question, arm, repeat, phase, corpus, documents, exchanges):
    start = monotonic()
    error = None
    try:
        reply = call(question["query"])
    except STATE_ERRORS as exc:
        error = str(exc)
        reply = Reply([], {}, True)
    ms = (monotonic() - start) * 1000
    hits = [fixture_id(path, corpus, {"alder", "birch", "cove"} if host == "all" else {host},
                       documents) for host, path in reply.hits]
    return {"id": question["id"], "arm": arm, "repeat": repeat, "phase": phase, "ms": ms,
            "reach": reach(question, arm if arm in ARMS else "files"),
            "ranks": score(question, hits), "hits": hits,
            "locators": reply.hits, "diagnostics": reply.diagnostics,
            "incomplete": reply.incomplete, "error": error, "wire": exchanges[:]}


def run_arm(out, work, bins, question_list, corpus, documents, arm, repeat, cgroup):
    artifact = out / f"{repeat}-{arm}"
    artifact.mkdir()
    private = work / f"{repeat}-{arm}"
    private.mkdir()
    resources = {"arm": arm, "repeat": repeat}
    grepmesh = bins / "grepmesh"
    token = secrets.token_hex(32)
    groups, indexes, ready = set(), [], {}
    env = instance_env(private, grepmesh, token)
    with ExitStack() as stack:
        exchanges = []
        drop_cache()
        with samples(cgroup, groups) as indexing:
            start = monotonic()
            if arm in {"spacedrive", "combined"}:
                binary = bins / ("latest" if arm == "spacedrive" else "compatible")
                args, cli, wrapper, data = start_sd(stack, groups, binary, env, private, artifact,
                                                    corpus / "cove")
                indexes.append(data)
            if arm in {"files", "combined"}:
                peer, server = port(), port()
                while server == peer:
                    server = port()
                peer_proxy, exchanges = stack.enter_context(wire_peer(peer))
                for host, address in (("birch", peer), ("alder", server)):
                    home = private / host
                    home.mkdir()
                    service_env = env.copy()
                    if host == "alder":
                        service_env.update(GREPMESH_OWNER_BIRCH=token, GREPMESH_DIRECT_READERS=
                                           json.dumps({"birch": [f"http://127.0.0.1:{peer_proxy}/mcp",
                                                                 "GREPMESH_OWNER_BIRCH"]}))
                        if arm == "combined":
                            service_env["GREPMESH_SPACEDRIVE_BIN"] = str(wrapper)
                    ready[host] = start_gm(stack, groups, grepmesh, artifact, home,
                                           corpus / host, host, address, service_env, token)
                    indexes.append(home / "db")
            resources["index_ms"] = (monotonic() - start) * 1000 if groups else 0
        resources.update(index_cpu_s=indexing[-1][0], index_peak_mib=max(rss for _, rss in indexing),
                         index_bytes=sum(filesystem_bytes(path) for path in indexes))
        write_json(artifact / "index-ready.json", ready)
        start = monotonic()
        with samples(cgroup, groups) as idle:
            sleep(IDLE_SECONDS)
        resources.update(idle_ms=(monotonic() - start) * 1000,
                         idle_cpu_s=idle[-1][0] - idle[0][0],
                         idle_peak_mib=max(rss for _, rss in idle))
        append(out / "resources.jsonl", resources)

        def federated(query, sources):
            return gm_search(rpc(server, token, "federated_search", {
                "query": query, "sources": sources, "limit": LIMIT,
                "file_hosts": ["alder", "birch"],
            }))

        implementations = {
            "rg": lambda q: rg_search(grepmesh / "rg", corpus, q),
            "spacedrive": lambda q: sd_search(json.loads(cmd(
                [*cli, "search", "files", "--mode", "normal", "--sort-field", "relevance",
                 "--sort-direction", "desc", "--limit", str(LIMIT), "--", q], env=env))),
            "files": lambda q: federated(q, ["files"]),
            "combined": lambda q: federated(q, ["files", "spacedrive"]),
            "files-control": lambda q: federated(q, ["files"]),
            "sd-oracle": lambda q: sd_search(direct_sd(args, env, q)),
        }
        for offset, question in enumerate(question_list):
            for label in call_plan(arm, repeat, offset):
                call = implementations[label]
                drop_cache()
                for phase in PHASES:
                    exchanges.clear()
                    append(out / "queries.jsonl", measure(call, question, label, repeat, phase,
                                                          corpus, documents, exchanges))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bins", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("out", type=Path)
    opt = parser.parse_args()
    cgroup, limits = unit()
    work, out, bins = (p.resolve() for p in (opt.work, opt.out, opt.bins))
    work.mkdir()
    out.mkdir(exist_ok=True)
    fixtures = generated_files(decode_rows((HERE / "corpus.jsonl").read_text()))
    corpus = work / "corpus"
    for doc, data in fixtures.items():
        path = corpus / doc
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    questions = [json.loads(line) for line in (HERE / "questions.jsonl").read_text().splitlines()]
    write_json(out / "runner.json", {
        "kernel": platform.release(), "os": platform.platform(),
        "cpu": Path("/proc/cpuinfo").read_text().split("model name", 1)[1].splitlines()[0].split(":")[1].strip(),
        "vcpus": os.cpu_count(), "cgroup": limits, "run_id": os.environ.get("GITHUB_RUN_ID"),
        "sha": os.environ.get("GITHUB_SHA"), "image": os.environ.get("ImageVersion"),
        "repeats": REPEATS, "idle_seconds": IDLE_SECONDS, "limit": LIMIT,
        "documents": len(fixtures), "corpus_bytes": sum(map(len, fixtures.values())),
        "versions": {
            name: cmd([binary, "--version"]).decode().strip()
            for name, binary in (("ripgrep", bins / "grepmesh" / "rg"),
                                 ("spacedrive_latest", bins / "latest" / "sd-linux-x86_64"),
                                 ("spacedrive_compatible", bins / "compatible" / "sd-linux-x86_64"))
        },
    })
    for name in ("queries.jsonl", "resources.jsonl", "errors.jsonl"):
        (out / name).touch(exist_ok=False)
    for repeat in range(1, REPEATS + 1):
        order = list(questions)
        random.Random(repeat).shuffle(order)
        arms = list(ARMS)
        for arm in arms[repeat - 1:] + arms[:repeat - 1]:
            print(f"Repeat {repeat}: {ARMS[arm]}", flush=True)
            try:
                run_arm(out, work, bins, order, corpus, fixtures, arm, repeat, cgroup)
            except (RuntimeError, *STATE_ERRORS) as exc:
                append(out / "errors.jsonl", {"arm": arm, "repeat": repeat, "error": str(exc)})
    from render_machine import render
    return render(out, questions)


if __name__ == "__main__":
    raise SystemExit(main())
