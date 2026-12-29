"""The COMMAND for check.py: ask_grepmesh.py GREPMESH QUESTION asks a running server through the command line client.
GREPMESH is the path of the client; GREPMESH_URL names the server. The client uses the same `search` tool as an MCP client."""
import json, subprocess, sys


def arguments(question):
    mode = "--regex" if question["regex"] else "--ignore-case"
    return ["--json", mode, "--in", question["path"], "--", question["query"]]


def reply(exit_code, output):
    """Exit code 0 is found, 1 is nothing found, everything else is an incomplete answer."""
    hits = [json.loads(line) for line in output.splitlines()]
    return {"paths": sorted({hit["path"] for hit in hits}), "complete": exit_code in (0, 1)}


if __name__ == "__main__":
    client, question = sys.argv[1], json.loads(sys.argv[2])
    r = subprocess.run([client] + arguments(question), stdout=subprocess.PIPE, text=True)
    print(json.dumps(reply(r.returncode, r.stdout), ensure_ascii=False))
