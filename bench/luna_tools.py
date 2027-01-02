"""Native search adapters and read-only public fixture access."""

from base64 import b64encode
from contextlib import contextmanager, ExitStack
import json
import secrets

from luna_protocol import RESULT_LIMIT, SCOPE, selected_sources
from machine_report import fixture_id
from run_machine import (cmd, gm_search, instance_env, port, rpc, sd_search,
                         start_gm, start_sd, wire_peer)


def rg_args(rg, corpus, args):
    base = [rg, "--no-config", "--null", "--sort", "path"]
    if args["mode"] == "files":
        mode = ["--files", f"--glob={args['query']}"]
    else:
        mode = ["--files-with-matches", "--ignore-case", f"--regexp={args['query']}"]
    return [*base, *mode, "--", *(corpus / part for part in SCOPE["rg"])]


def sd_args(cli, args):
    return [*cli, "search", "files", "--mode", args["mode"], "--sort-field", "relevance",
            "--sort-direction", "desc", "--limit", str(RESULT_LIMIT), "--", args["query"]]


def gm_args(arm, args):
    return {"query": args["query"], "sources": selected_sources(arm, args["where"]),
            "limit": RESULT_LIMIT, "file_hosts": ["alder", "birch"]}


def normalize_hits(hits, corpus, documents, arm):
    """Preserve native order, duplicate hits and unmapped slots."""
    return [fixture_id(path, corpus, set(SCOPE[arm]) if host == "all" else {host} & set(SCOPE[arm]),
                       documents) for host, path in hits[:RESULT_LIMIT]]


def read_public(arm, path, documents):
    if path not in documents or path.split("/", 1)[0] not in SCOPE[arm]:
        return {"error": "path_not_found"}, None
    data = documents[path]
    if path.endswith(".png"):
        return {"path": path}, "data:image/png;base64," + b64encode(data).decode("ascii")
    return {"path": path, "text": data.decode("utf-8")}, None


def source_states(value):
    states = ("ok", "timeout", "error", "unavailable", "owner_only", "not_configured")
    return {name: (v["state"] if v["state"] in states else "unavailable")
            for name, v in value.items() if name in ("files", "spacedrive")}


def source_failed(arm, where, partial, states):
    # Pure benchmark policy: classify the observed reply against selected sources.
    return bool(partial or any(states.get(name) != "ok" for name in selected_sources(arm, where)))


@contextmanager
def search_setup(arm, bins, work, corpus, documents):
    """One native setup per arm block, reused by independent model trials."""
    work.mkdir()
    grepmesh = bins / "grepmesh"
    token = secrets.token_hex(32)
    env = instance_env(work, grepmesh, token)
    groups = set()
    with ExitStack() as stack:
        if arm in {"spacedrive", "combined"}:
            binary = bins / ("latest" if arm == "spacedrive" else "compatible")
            _, cli, wrapper, _ = start_sd(stack, groups, binary, env, work, work, corpus / "cove")
        if arm in {"files", "combined"}:
            peer, server = port(), port()
            while peer == server:
                server = port()
            proxy, _ = stack.enter_context(wire_peer(peer))
            for host, address in (("birch", peer), ("alder", server)):
                home = work / host
                home.mkdir()
                service_env = env.copy()
                if host == "alder":
                    service_env.update(GREPMESH_OWNER_BIRCH=token, GREPMESH_DIRECT_READERS=json.dumps(
                        {"birch": [f"http://127.0.0.1:{proxy}/mcp", "GREPMESH_OWNER_BIRCH"]}))
                    if arm == "combined":
                        service_env["GREPMESH_SPACEDRIVE_BIN"] = str(wrapper)
                start_gm(stack, groups, grepmesh, work, home, corpus / host, host, address,
                         service_env, token)

        def search(args):
            states = {}
            failed = False
            if arm == "rg":
                raw = cmd(rg_args(grepmesh / "rg", corpus, args), env=env, codes=(0, 1))
                hits = [("all", p) for p in raw.decode().split("\x00")[:-1]]
                incomplete = len(hits) > RESULT_LIMIT
            elif arm == "spacedrive":
                reply = sd_search(json.loads(cmd(sd_args(cli, args), env=env)))
                hits, incomplete = reply.hits, reply.incomplete
            else:
                value = rpc(server, token, "federated_search", gm_args(arm, args))
                reply = gm_search(value)
                hits, incomplete = reply.hits, reply.incomplete
                states = source_states(reply.diagnostics)
                failed = source_failed(arm, args["where"], value["partial"], states)
            return {"hits": normalize_hits(hits, corpus, documents, arm),
                    "incomplete": incomplete, "source_states": states, "source_failed": failed}

        yield search
