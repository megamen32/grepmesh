#!/usr/bin/env python3
"""Read-only isolated child proof; token slots and issuer state are never modified."""
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.error
import urllib.request

manifest_path = pathlib.Path(sys.argv[1]).resolve(strict=True)
binary = str(pathlib.Path(sys.argv[2]).resolve(strict=True))
manifest = json.loads(manifest_path.read_text())
tokens = [pathlib.Path(manifest[name]).read_text().strip() for name in (
    "GREPMESH_QA_TOKEN_A_USER1_FILE", "GREPMESH_QA_TOKEN_A_USER2_FILE", "GREPMESH_QA_TOKEN_B_USER1_FILE")]
assert all(tokens)
launcher = pathlib.Path(__file__).with_name("child_oauth_servers.py")
server = subprocess.Popen([sys.executable, str(launcher), "--manifest", str(manifest_path), "--binary", binary])
meta = {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/tasks": {}}}}}

def request(port, token, method, params):
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2026-07-28", "Mcp-Method": method}
    if method == "tools/call":
        headers["Mcp-Name"] = params["name"]
    if method.startswith("tasks/"):
        headers["Mcp-Name"] = params["taskId"]
    payload = json.dumps({"jsonrpc": "2.0", "id": 71, "method": method, "params": params}).encode()
    return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/mcp/child", data=payload, headers=headers), timeout=15)

def rpc(port, token, method, params):
    return json.load(request(port, token, method, params))

try:
    for port in (29419, 29420):
        for _ in range(100):
            try:
                urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/mcp/child", data=b"{}", headers={"Content-Type":"application/json"}), timeout=1)
            except urllib.error.HTTPError as error:
                if error.code == 401:
                    break
            except OSError:
                pass
            if server.poll() is not None:
                raise RuntimeError("isolated child exited")
            time.sleep(.1)
        else:
            raise RuntimeError("isolated child did not start")
    discovered = rpc(29419, tokens[0], "server/discover", meta)
    assert discovered["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/tasks"] == {}
    created = rpc(29419, tokens[0], "tools/call", {**meta, "name":"search", "arguments":{
        "query":"harmless-child-a-root-a-search-marker", "hosts":"local", "roots":["fixture-root-a"],
        "mode":"literal", "wait_ms":500, "verbose":True}})
    assert created["result"]["resultType"] == "task", "task not created"
    task = created["result"]["taskId"]
    task_params = {**meta, "taskId":task}
    try:
        cross_user = rpc(29419, tokens[1], "tasks/get", task_params)
        assert "error" in cross_user, "other principal read task"
    except urllib.error.HTTPError as error:
        assert error.code in (401,403), "unexpected cross-user HTTP status"
    for port, token in ((29419, tokens[2]), (29420, tokens[0])):
        try:
            rpc(port, token, "tasks/get", task_params)
            raise AssertionError("cross-audience token was accepted")
        except urllib.error.HTTPError as error:
            assert error.code in (401,403), "unexpected cross-audience HTTP status"
    with request(29419, tokens[0], "subscriptions/listen", {**meta, "notifications":{"taskIds":[task]}}) as stream:
        messages = []
        while True:
            line = stream.readline().decode()
            assert line, "subscription ended before completion"
            if not line.startswith("data: "):
                continue
            item = json.loads(line[6:])
            messages.append(item)
            if item.get("method") == "notifications/tasks" and item["params"]["status"] == "completed":
                break
        assert messages[0]["method"] == "notifications/subscriptions/acknowledged"
        assert all(m["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"] == 71 for m in messages)
    result = rpc(29419, tokens[0], "tasks/get", task_params)["result"]
    assert result["status"] == "completed" and "harmless-child-a-root-a-search-marker" in json.dumps(result["result"])
    print("PASS real issuer: child discovery, real search, SSE completion, inline result, same-audience cross-user denial, cross-audience denial", flush=True)
finally:
    server.terminate()
    server.wait(timeout=20)
