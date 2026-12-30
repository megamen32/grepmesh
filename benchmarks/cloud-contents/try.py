"""try.py BIN_DIR WORK_DIR REMOTE INDEX ANSWERS.json : builds the index of REMOTE with an empty cache, starts a
server of its own on a free local port and runs check.py against it. Nothing of an installed GrepMesh is used.
With --change it then changes the files of a REMOTE that is a local folder and checks the update."""
import json, os, pathlib, shutil, socket, subprocess, sys, time, urllib.request

HERE = pathlib.Path(__file__).parent


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def settings(work, port, remote, index, rclone):
    return {"host_id": "try", "root": str(work / "empty"), "bind": "127.0.0.1:%d" % port, "index_enabled": False,
            "cloud_contents": {"disks": [{"remote": remote, "index": index}], "rclone": rclone,
                               "cache_dir": str(work / "cache")}}


def shown(remote):
    name, folder = remote.split(":", 1)
    return name + ":" + ("/" + folder.strip("/") if folder.strip("/") else "")


def environment(url):
    keep = {k: v for k, v in os.environ.items() if not k.startswith("GREPMESH_")}
    return {**keep, "GREPMESH_URL": url, "RUST_LOG": "warn"}


class Trial:
    def __init__(self, bin_dir, work, remote, index):
        self.bin, self.work, self.root = pathlib.Path(bin_dir).resolve(), pathlib.Path(work).resolve(), shown(remote)
        (self.work / "empty").mkdir(parents=True, exist_ok=True)
        port = free_port()
        self.env = environment("http://127.0.0.1:%d/mcp" % port)
        self.health = "http://127.0.0.1:%d/health" % port
        self.config = self.work / "config.json"
        rclone = os.environ.get("RCLONE", "rclone")
        self.config.write_text(json.dumps(settings(self.work, port, remote, index, rclone)))

    def server_command(self, *more):
        return [str(self.bin / "grepmesh-mcp"), "--config", str(self.config), *more]

    def update(self):
        r = subprocess.run(self.server_command("--cloud-contents-update"), env=self.env, stdout=subprocess.PIPE, text=True)
        print("update:", r.stdout.strip(), flush=True)
        r.check_returncode()
        return json.loads(r.stdout)

    def __enter__(self):
        self.server = subprocess.Popen(self.server_command(), env=self.env)
        for _ in range(100):
            try:
                urllib.request.urlopen(self.health, timeout=1).read()
                return self
            except OSError:
                time.sleep(0.1)
        self.server.kill()
        self.server.wait()
        raise SystemExit("the server did not start")

    def __exit__(self, *_):
        self.server.terminate()
        self.server.wait(20)

    def check(self, answers):
        ask = [sys.executable, str(HERE / "ask_grepmesh.py"), str(self.bin / "grepmesh")]
        return subprocess.run([sys.executable, str(HERE / "check.py"), answers, self.root, *ask], env=self.env).returncode

    def find(self, text):
        """The paths below the disk that hold `text`."""
        r = subprocess.run([str(self.bin / "grepmesh"), "--json", "--in", self.root, "--", text], env=self.env,
                           stdout=subprocess.PIPE, text=True)
        assert r.returncode in (0, 1), "incomplete answer"
        return sorted({json.loads(line)["path"][len(self.root) + 1:] for line in r.stdout.splitlines()})


def change(trial, folder):
    """One file changed, one deleted, one renamed, one added: only two new contents are downloaded."""
    files = sorted(p for p in folder.glob("notes/*.md"))[:3]
    old = [p.read_text().splitlines()[0] for p in files]
    names = [str(p.relative_to(folder)) for p in files]
    for name, line in zip(names, old):
        assert trial.find(line) == [name], name
    files[0].write_text("changedword one\n")
    files[1].unlink()
    files[2].rename(folder / "notes/renamed file.md")
    (folder / "added.txt").write_text("addedword two\n")
    report = trial.update()
    assert trial.find("changedword one") == [names[0]]
    assert trial.find("addedword two") == ["added.txt"]
    assert trial.find(old[0]) == [] and trial.find(old[1]) == []
    assert trial.find(old[2]) == ["notes/renamed file.md"]
    # A folder on this machine has no quick checksums, so the renamed file is read once more.
    assert report["downloaded_files"] == 3, report
    assert trial.update()["uploaded_bytes"] == 0
    print("change: ok")


def many_updates(trial, folder):
    """Every update adds a small part to the index; when there are many, they become one."""
    for n in range(18):
        (folder / ("small-%d.txt" % n)).write_text("smallword%d here\n" % n)
        report = trial.update()
    (folder / "small-3.txt").unlink()
    assert report["packs"] < 10, report
    trial.update()
    for n in range(18):
        assert trial.find("smallword%d here" % n) == ([] if n == 3 else ["small-%d.txt" % n]), n
    print("many updates: ok")


def main(bin_dir, work, remote, index, answers, *flags):
    trial = Trial(bin_dir, work, remote, index)
    trial.update()
    shutil.rmtree(trial.work / "cache")
    with trial:
        failed = trial.check(answers)
        if not failed and "--change" in flags:
            folder = pathlib.Path(answers.removesuffix("-answers.json"))
            change(trial, folder)
            many_updates(trial, folder)
    return failed


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
