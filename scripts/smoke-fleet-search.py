#!/usr/bin/env python3
"""Set GREPMESH_FLEET_SMOKE to a local JSON configuration file containing
{"origin":"https://hub.example","token_file":"/private/non-admin-bearer"}.
Run on the deployment controller. Optional hosts overrides must cover the whole
fleet. The token file contains the raw bearer. Output contains no file bodies.
"""
import concurrent.futures
import fnmatch
import http.client
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import quote, urlsplit


MANIFEST = {"query":"Version:", "root":"/opt/grepmesh-custom", "file":"onnxruntime-manifest.txt"}
FIXTURES = {
    "server-100":{"query":"aifence-js-executor", "file":"*/docker-images/image-aifence-js-executor*.txt"},
    "server-88":MANIFEST, "server-44":MANIFEST,
    "mac-mini":{"query":"com.grepmesh.mcp", "root":"/Users/roomhacker/Library/LaunchAgents",
                "file":"com.grepmesh.mcp.plist"},
    "server-44-yadisk":{"tool":"find_paths", "query":"chat.go", "file":"chat.go"},
    "server-88-cloud-full":{"query":"aifence-js-executor", "file":"*aifence-js-executor*",
                            "metadata_only":True},
}


class Session:
    def __init__(self, origin, path, token):
        self.conn = http.client.HTTPSConnection(origin.hostname, origin.port, timeout=15)
        self.path = path
        self.headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                        "Accept": "application/json, text/event-stream"}
        self.seq = 0

    def rpc(self, method, params, notify=False):
        self.seq += 1
        message = dict(jsonrpc="2.0", method=method, params=params)
        if not notify:
            message["id"] = self.seq
        self.conn.request("POST", self.path, json.dumps(message), self.headers)
        response = self.conn.getresponse()
        body = response.read()
        if not 200 <= response.status < 300:
            raise ValueError(f"HTTP {response.status} during {method}")
        if session := response.getheader("Mcp-Session-Id"):
            self.headers["Mcp-Session-Id"] = session
        if notify:
            return
        if response.getheader("Content-Type", "").startswith("text/event-stream"):
            replies = (json.loads(line[5:]) for line in body.splitlines() if line.startswith(b"data:"))
            reply = next(item for item in replies if item.get("id") == self.seq)
        else:
            reply = json.loads(body)
        if "error" in reply:
            raise ValueError(f"RPC {method} failed ({reply['error'].get('code')})")
        return reply["result"]

    def __enter__(self):
        self.rpc("initialize", {"protocolVersion":"2025-06-18","capabilities":{},
                                "clientInfo":{"name":"grepmesh-fleet-smoke","version":"1"}})
        self.rpc("notifications/initialized", {}, True)
        return self

    def __exit__(self, *_):
        try:
            if "Mcp-Session-Id" in self.headers:
                self.conn.request("DELETE", self.path, headers=self.headers)
                self.conn.getresponse().read()
        finally:
            self.conn.close()

    def call(self, name, args):
        result = self.rpc("tools/call", {"name":name, "arguments":args})
        if result.get("isError"):
            raise ValueError(f"{name} returned a tool error")
        if "structuredContent" in result:
            return result["structuredContent"]
        return json.loads(result["content"][0]["text"])


def main():
    default_config = Path.home() / ".config/grepmesh/fleet-smoke.json"
    config_file = Path(os.environ.get("GREPMESH_FLEET_SMOKE", default_config))
    if not config_file.is_file():
        raise ValueError("set GREPMESH_FLEET_SMOKE to the controller smoke configuration file")
    cfg = json.loads(config_file.read_text())
    origin = urlsplit(cfg["origin"])
    if origin.scheme != "https" or not origin.hostname or origin.username or origin.password:
        raise ValueError("origin must be the HTTPS GPTAdmin endpoint")
    token = Path(cfg["token_file"]).read_text().strip()
    with Session(origin, "/mcp", token) as hub:
        identity = hub.call("exec", {"code":"return await mcp.call('hub','access_clients',{action:'whoami'});"})
        while isinstance(identity, dict) and "result" in identity and "access_mode" not in identity:
            identity = identity["result"]
        if not (identity.get("access_mode") == "full" and identity.get("admin") is False
                and identity.get("profile_id") == "" and identity.get("client_id")):
            raise ValueError("smoke requires a verified non-admin full-mode client with an empty profile")
    child_name = cfg.get("child", "roomhacker-server-100-grepmesh")
    if child_name.lower() != "roomhacker-server-100-grepmesh":
        raise ValueError("use the ordinary server-100 GrepMesh child")
    path = "/server/" + quote(child_name, safe="") + "/mcp"
    hosts = cfg.get("hosts", FIXTURES)
    if hosts.keys() != FIXTURES.keys():
        raise ValueError("configure one fixture for every fleet host")

    def check(host):
        case = hosts[host]
        tool = case.get("tool", "search")
        with Session(origin, path, token) as child:
            args = {"query":case["query"], "hosts":[host], "max_matches":20, "verbose":True, "wait_ms":500}
            if case.get("root"):
                args.update(mode="literal", roots=[case["root"]], path_globs=["**/" + case["file"]])
            if tool == "find_paths":
                args = {"query":case["query"], "hosts":[host], "limit":20}
            elif tool != "search":
                raise ValueError("expected a search or find_paths fixture")
            data = child.call(tool, args)
            deadline = time.monotonic() + 90
            while data.get("state") == "running" and time.monotonic() < deadline:
                time.sleep(.2)
                data = child.call("search_status", {"job_id":data["job_id"]})
        rows = data.get("host_status", [])
        if data.get("state") in ("failed", "running") or len(rows) != 1 or rows[0].get("host_id") != host:
            raise ValueError("missing terminal host status")
        row = rows[0]
        diagnostic = str(row.get("error", "")).lower()
        # Cloud shards may legitimately return a documented partial result after
        # their global deadline. Preserve and report that limitation, while
        # rejecting ACL refusals and all other unexpected host failures.
        if (host == "server-88-cloud-full" and row.get("state") in ("metadata_only", "partial")
                and "acl" not in diagnostic
                and ("deadline" in diagnostic or "shard" in diagnostic or row.get("state") == "metadata_only")):
            return "partial_cloud"
        if row.get("ok") is not True or row.get("state", "ok") != "ok" or row.get("error"):
            raise ValueError("host search failed: " + str(row.get("state")))
        for hit in data.get("results", []):
            pattern = case["file"]
            if "/" not in pattern:
                pattern = "*/" + pattern
            matches = fnmatch.fnmatchcase(hit.get("path", ""), pattern)
            content = tool == "find_paths" or case["query"] in hit.get("text", "")
            if hit.get("host_id") == host and matches and content:
                return "hit"
        raise ValueError("expected fixture missing")

    failures = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(hosts), 8)) as pool:
        pending = {host:pool.submit(check, host) for host in hosts}
        for host, future in pending.items():
            try:
                print(host, future.result())
            except Exception as error:
                failures.append(host)
                print(host, "FAIL", error, file=sys.stderr)
    return bool(failures)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, OSError, ValueError) as error:
        sys.exit(f"Fleet smoke failed: {error}")
