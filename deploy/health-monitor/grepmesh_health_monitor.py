#!/usr/bin/env python3
"""grepmesh-health-monitor — R3 monitoring for the GrepMesh console stack.

Checks (each run):
  1. grepmesh-mcp systemd unit active + /health responds
  2. mesh peer health: named services, direct peers and signed cloud bridges
  3. anonymous console requests are denied
  4. nginx: 499/5xx rate on GrepMesh-related paths (client-aborted or failed
     requests — the visible symptom of slow/broken search)

Alerting: incidents via notify.bezrabotnyi.com (NOTIFY_CENTER_* env), one per
breakage and one per recovery. An alert that was not delivered is retried on
the next run. State persists in /var/lib/grepmesh-monitor/state.json.

A host under repair can be paused until a set time in PAUSES_PATH:
  {"mac-mini": {"until": "2026-12-27T12:00:00+03:00", "reason": "..."}}
Write {} there to end every pause.
"""
import json
import os
import re
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request
import urllib.parse
from datetime import datetime
from pathlib import Path

STATE_PATH = Path("/var/lib/grepmesh-monitor/state.json")
ENV_PATHS = ("/run/atv-ha/runtime.env", "/etc/default/autotelegramviews")
SEVERITY = "important"  # the highest one this token may send
PAUSES_PATH = Path("/etc/grepmesh-mcp/monitor-pauses.json")
LOG_PATH = Path("/var/log/nginx/access.log")
WINDOW_SECONDS = 300
ABORT_THRESHOLD = 20  # 499s on mesh paths within the window

# Direct peers follow the installed GrepMesh configuration, not a stale fleet list.
PEER_CONFIG = Path("/etc/grepmesh-mcp/native.json")
CONSOLE_URL = "http://127.0.0.1:9419/api/catalog"
BRIDGES = {
    "bridge-server-100-cloud-text": "http://127.0.0.1:19437/health",
    "bridge-server-44-cloud-text": "http://127.0.0.1:19445/health",
    "bridge-server-44-cloud-ocr": "http://127.0.0.1:19446/health",
    "reader-server-100-cloud-full": "http://127.0.0.1:19461/health",
}
MESH_PATH_MARKERS = (
    "/api/search", "/ui/console", "/api/browser/grepmesh",
)
RELAY_PATH_MARKER = "/server/grepmesh/mcp"
USER_ABORT_THRESHOLD = 10   # user-facing 499/5xx within the window
RELAY_CHURN_THRESHOLD = 200  # peer relay aborts (background churn) within the window
ACCESS_LINE = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+)[^"]*" (\d{3}) '
)


def parse_env(text):
    """NOTIFY_CENTER_* settings; quotes around a value are syntax, not value."""
    env = {}
    for line in text.splitlines():
        if line.startswith("NOTIFY_CENTER_") and "=" in line:
            key, value = line.strip().split("=", 1)
            env[key] = "".join(shlex.split(value))
    return env


def active_pauses(pauses, now):
    """Hosts whose pause has not expired."""
    return {host for host, pause in pauses.items()
            if datetime.fromisoformat(pause["until"]).timestamp() > now}


def split_paused(problems, paused):
    """Peer problems that count, and those of paused hosts."""
    def is_paused(problem):
        return problem.split(":", 1)[0] in paused
    return ([p for p in problems if not is_paused(p)], [p for p in problems if is_paused(p)])


def alert_due(now_bad, reported_bad):
    """The alert that brings the recipient up to date, or None."""
    if now_bad == reported_bad:
        return None
    return "bad" if now_bad else "good"


def load_pauses(now):
    try:
        return active_pauses(json.loads(PAUSES_PATH.read_text()), now)
    except FileNotFoundError:
        return set()
    except Exception as error:
        print(f"pauses ignored: {type(error).__name__}", file=sys.stderr)
        return set()


def load_state():
    try:
        return json.loads(STATE_PATH.read_text())
    except Exception:
        return {}


def save_state(state):
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state))
    tmp.replace(STATE_PATH)


def check_unit():
    try:
        out = subprocess.run(
            ["systemctl", "is-active", "grepmesh-mcp.service"],
            capture_output=True, text=True, timeout=15,
        ).stdout.strip()
        if out != "active":
            return f"grepmesh-mcp unit is {out}"
    except Exception as error:
        return f"grepmesh-mcp unit check failed: {error}"
    try:
        with urllib.request.urlopen("http://127.0.0.1:9419/health", timeout=8) as response:
            if response.status != 200:
                return f"grepmesh /health returned {response.status}"
    except Exception as error:
        return f"grepmesh /health failed: {error}"
    return None


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def open_health(url, timeout):
    return urllib.request.build_opener(NoRedirect()).open(url, timeout=timeout)


def configured_peers():
    config = json.loads(PEER_CONFIG.read_text())
    rows = config.get("peers")
    if not isinstance(rows, list):
        raise ValueError("invalid peer list")
    peers = dict(BRIDGES)
    for row in rows:
        name = row["host_id"]
        endpoint = urllib.parse.urlsplit(row["routable_url"])
        if (not isinstance(name, str) or not name or name in peers
                or endpoint.scheme not in ("http", "https")
                or not endpoint.hostname or endpoint.username or endpoint.password
                or endpoint.query or endpoint.fragment or not endpoint.path.endswith("/mcp")):
            raise ValueError("invalid or duplicate configured peer")
        peers[name] = urllib.parse.urlunsplit((
            endpoint.scheme, endpoint.netloc, endpoint.path[:-4] + "/health", "", ""))
    return peers


def check_named_services():
    import secrets
    entries = shlex.split(PEER_CONFIG.with_name("mesh.env").read_text(), comments=True)
    env = dict(item.split("=", 1) for item in entries)
    grants = json.loads(env["GREPMESH_TRUSTED_READERS"])
    problems = []
    for peer, host in grants.items():
        request = {"peer": peer, "service": "grepmesh", "task_id": str(secrets.randbits(128)),
                   "body": {"name": "hello"}}
        result = subprocess.run(["/usr/bin/curl", "-qfsS", "--max-time", "5", "--noproxy", "*",
                                 "--unix-socket", "/var/lib/meshd/core.sock", "-H", "Content-Type: application/json",
                                 "-d", "@-", "http://localhost/v1/send"],
                                input=json.dumps(request).encode(), capture_output=True, timeout=7)
        if result.returncode or json.loads(result.stdout).get("host") != host:
            problems.append(f"{host}: GrepMesh service unavailable via meshd")
    return problems


def check_peers():
    try:
        problems = check_named_services()
    except Exception as error:
        problems = ["meshd: " + type(error).__name__]
    try:
        peers = configured_peers()
    except Exception as error:
        return ["peer configuration: " + type(error).__name__]
    for name, url in peers.items():
        try:
            with open_health(url, timeout=6) as response:
                if response.status != 200:
                    problems.append(f"{name}: HTTP {response.status}")
        except urllib.error.HTTPError as error:
            # Only a deliberate authentication refusal establishes a protected
            # peer is responding. Redirects and server errors are failures.
            if error.code not in (401, 403):
                problems.append(f"{name}: HTTP {error.code}")
        except Exception as error:
            problems.append(f"{name}: {type(error).__name__}")
    return problems or None


def check_console():
    try:
        with open_health(CONSOLE_URL, timeout=8) as response:
            return f"console unexpectedly returned {response.status} without login"
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            return None
        return f"console returned {error.code}"
    except Exception as error:
        return f"console unreachable: {type(error).__name__}"


def check_nginx_aborts():
    if not LOG_PATH.exists():
        return None, 0
    cutoff = time.time() - WINDOW_SECONDS
    user_aborts = 0
    relay_churn = 0
    try:
        with LOG_PATH.open("r", errors="replace") as log:
            log.seek(0, 2)
            size = log.tell()
            log.seek(max(0, size - 4 * 1024 * 1024))
            if size > 4 * 1024 * 1024:
                log.readline()
            for line in log:
                match = ACCESS_LINE.match(line)
                if not match:
                    continue
                try:
                    stamp = time.mktime(time.strptime(match.group(2)[:20], "%d/%b/%Y:%H:%M:%S"))
                except ValueError:
                    continue
                if stamp < cutoff:
                    continue
                status = match.group(5)
                path = match.group(4)
                if status.startswith("5") and any(marker in path for marker in MESH_PATH_MARKERS):
                    user_aborts += 1
                elif status == "499":
                    if any(marker in path for marker in MESH_PATH_MARKERS):
                        user_aborts += 1
                    elif RELAY_PATH_MARKER in path:
                        relay_churn += 1
    except Exception:
        return None, 0
    if user_aborts >= USER_ABORT_THRESHOLD:
        return f"{user_aborts} failed/aborted user-facing mesh requests in {WINDOW_SECONDS // 60} min", user_aborts
    if relay_churn >= RELAY_CHURN_THRESHOLD:
        return f"{relay_churn} peer relay aborts in {WINDOW_SECONDS // 60} min (mesh relay churn)", relay_churn
    return None, user_aborts + relay_churn


def notice(kind, title, detail, env):
    """The event for Notice Place; a recovery closes the incident with the same dedup_key."""
    about = {
        "schema": "notify.event.v1",
        "project": env.get("NOTIFY_CENTER_PROJECT", "grepmesh"),
        "recipient": env.get("NOTIFY_CENTER_RECIPIENT", "me"),
        "dedup_key": "grepmesh-health",
    }
    if kind == "good":
        return {**about, "action": "resolve"}
    return {**about, "kind": "incident", "event_type": "service_check",
            "severity": SEVERITY, "title": title, "body": detail[:4000]}


def send_incident(kind, title, detail, env, since):
    token = env.get("NOTIFY_CENTER_TOKEN", "")
    if not token:
        print(f"no NOTIFY_CENTER_TOKEN; alert not sent: {title}", file=sys.stderr)
        return False
    body = json.dumps(notice(kind, title, detail, env))
    request = urllib.request.Request(
        env.get("NOTIFY_CENTER_EVENT_URL", "https://notify.bezrabotnyi.com/v1/events"),
        data=body.encode(),
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/json",
            "Idempotency-Key": f"grepmesh-health-{kind}-{since}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return 200 <= response.status < 300
    except urllib.error.HTTPError as error:
        reason = error.read(300).decode(errors="replace")
        print(f"alert delivery failed: {error}: {reason}", file=sys.stderr)
        return False
    except Exception as error:
        print(f"alert delivery failed: {error}", file=sys.stderr)
        return False


def main():
    env = {}
    for path in ENV_PATHS:
        try:
            with open(path) as handle:
                env = parse_env(handle.read())
            if env:
                break
        except (OSError, ValueError):
            continue

    now = int(time.time())
    problems = []
    service = check_unit()
    if service:
        problems.append(service)
    peers, paused = split_paused(check_peers() or [], load_pauses(now))
    if peers:
        problems.append("peers down: " + ", ".join(peers))
    adapter = check_console()
    if adapter:
        problems.append(adapter)
    aborts_problem, aborts = check_nginx_aborts()
    if aborts_problem:
        problems.append(aborts_problem)

    state = load_state()
    now_bad = bool(problems)
    since = state.get("since", now) if state.get("bad") == now_bad else now
    detail = "; ".join(problems) if problems else "all checks green"
    note = " | paused: " + ", ".join(paused) if paused else ""
    print(f"grepmesh health: {'BAD' if now_bad else 'OK'} | {detail} | 499/5xx={aborts}{note}")

    # "reported_bad" is what the recipient was last told, not what was seen.
    reported_bad = bool(state.get("reported_bad"))
    due = alert_due(now_bad, reported_bad)
    if due:
        title = "GrepMesh: деградация поиска" if due == "bad" else "GrepMesh: восстановлено"
        if send_incident(due, title, detail, env, since):
            reported_bad = now_bad
    state.update({"bad": now_bad, "since": since, "reported_bad": reported_bad,
                  "checked_at": now, "last_detail": detail})
    save_state(state)
    return 1 if now_bad else 0


if __name__ == "__main__":
    sys.exit(main())
