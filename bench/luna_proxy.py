#!/usr/bin/env python3
"""Keep proxy credentials outside the loopback-only native measurement unit."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import socket
import subprocess
from threading import Thread
from urllib.parse import urlsplit
from urllib.request import (HTTPRedirectHandler, ProxyHandler, Request, build_opener)

from luna_protocol import MODEL, TRIAL_SECONDS, reported_model, usage

BODY_LIMIT = 2 << 20


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


def endpoint_ok(url):
    try:
        parsed = urlsplit(url)
        return (parsed.scheme == "https" and bool(parsed.hostname)
                and not (parsed.username or parsed.password or parsed.query or parsed.fragment)
                and parsed.path.endswith("/responses") and not any(c.isspace() for c in url))
    except ValueError:
        return False


def admit(payload):
    return isinstance(payload, dict) and payload.get("model") == MODEL and payload.get("store") is False


def relay(url, key, body, timeout):
    # No redirects, ambient proxy configuration, or forwarding of caller headers.
    opener = build_opener(ProxyHandler({}), NoRedirect())
    req = Request(url, body, {"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with opener.open(req, timeout=timeout) as response:
        raw = response.read(BODY_LIMIT + 1)
    if len(raw) > BODY_LIMIT:
        raise ValueError("response too large")
    return raw


def handler_for(url, key):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if self.path != "/responses" or not 0 < length <= BODY_LIMIT:
                    self.send_error(400)
                    return
                self.connection.settimeout(TRIAL_SECONDS)
                body = self.rfile.read(length)
                if not admit(json.loads(body)):
                    self.send_error(400)
                    return
                raw = relay(url, key, body, TRIAL_SECONDS)
            except (OSError, ValueError):
                self.send_error(502)
                return
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except OSError:
                pass  # A timed-out trial closed its loopback connection.

        def log_message(self, *_):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    opts = parser.parse_args()
    if os.getenv("RUNNER_ENVIRONMENT") != "github-hosted" or any(
            name in socket.gethostname() for name in ("server-100", "server-88", "server-44")):
        parser.exit(1, "Luna relay requires a GitHub-hosted runner.\n")
    url, key = os.getenv("LUNA_RESPONSES_URL", ""), os.getenv("LUNA_API_KEY", "")
    if not key or not endpoint_ok(url):
        parser.exit(1, "Configure the two Luna workflow secrets before dispatch.\n")
    if opts.probe:
        try:
            body = json.dumps({"model": MODEL, "input": "Reply OK.", "store": False,
                               "max_output_tokens": 128}).encode()
            response = json.loads(relay(url, key, body, 20))
            ok = bool(reported_model(response) and usage(response) is not None
                      and response.get("status") in {"completed", "incomplete"})
        except (OSError, ValueError, AttributeError):
            ok = False
        if not ok:
            parser.exit(1, "Luna proxy did not return the requested model and usage.\n")
        return 0
    command = opts.command[1:] if opts.command[:1] == ["--"] else opts.command
    if not command:
        parser.error("supply the native measurement command after --")
    native_env = {k: v for k, v in os.environ.items() if k not in {"LUNA_RESPONSES_URL", "LUNA_API_KEY"}}
    with ThreadingHTTPServer(("127.0.0.1", 0), handler_for(url, key)) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            return subprocess.run([*command, "--model-port", str(server.server_port)],
                                  env=native_env, check=False).returncode
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    raise SystemExit(main())
