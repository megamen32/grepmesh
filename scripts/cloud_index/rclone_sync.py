#!/usr/bin/env python3
"""Build the small local content cache consumed by the `cloud` source.

The listing is the only complete cloud operation. Objects are copied only when
their size or modification time changed; removed objects disappear from the
cache on the same pass.
"""
import argparse, json, os, pathlib, re, subprocess, tempfile, zipfile

def text_of(path):
    raw = path.read_bytes()
    if path.suffix.lower() == '.docx':
        try:
            with zipfile.ZipFile(path) as archive:
                raw = archive.read('word/document.xml')
            return re.sub(r'<[^>]+>', ' ', raw.decode('utf-8', 'ignore'))
        except (KeyError, zipfile.BadZipFile):
            return None
    if path.suffix.lower() == '.pdf':
        return re.sub(r'\s+', ' ', raw.decode('latin-1', 'ignore'))
    if b'\0' in raw:
        return None
    return raw.decode('utf-8', 'ignore')

def sync(rclone, remote, cache):
    cache = pathlib.Path(cache); cache.mkdir(parents=True, exist_ok=True)
    name = remote.replace(':', '_').replace('/', '_')
    root = cache / name; root.mkdir(exist_ok=True)
    listing = json.loads(subprocess.check_output([rclone, 'lsjson', '--recursive', '--files-only', remote]))
    old_path = cache / (name + '.json')
    old = {item['Path']: item for item in json.loads(old_path.read_text())} if old_path.exists() else {}
    current = []
    downloaded = 0
    for item in listing:
        path = item['Path']; target = root / path
        previous = old.get(path)
        if previous != item or not target.is_file() or not target.with_name(target.name + '.text').is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
                tmp_name = tmp.name
            try:
                subprocess.check_call([rclone, 'copyto', remote.rstrip('/') + '/' + path, tmp_name])
                os.replace(tmp_name, target)
                downloaded += item.get('Size', 0)
            finally:
                pathlib.Path(tmp_name).unlink(missing_ok=True)
        text = text_of(target)
        if text is not None:
            text_target = target.with_name(target.name + '.text')
            text_target.write_text(text)
        current.append(item)
    keep = {item['Path'] for item in current}
    for path in sorted(root.rglob('*'), reverse=True):
        if path.is_file() and str(path.relative_to(root)) not in keep: path.unlink()
        elif path.is_dir() and not any(path.iterdir()): path.rmdir()
    old_path.write_text(json.dumps(current, ensure_ascii=False, sort_keys=True))
    return len(current), downloaded

if __name__ == '__main__':
    p = argparse.ArgumentParser(); p.add_argument('--rclone', default='rclone'); p.add_argument('--remote', required=True); p.add_argument('--cache', required=True)
    args = p.parse_args(); files, bytes_read = sync(args.rclone, args.remote, args.cache)
    print(f'files={files} downloaded_bytes={bytes_read}')
