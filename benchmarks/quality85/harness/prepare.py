#!/usr/bin/env python3
"""Freeze only preregistered benchmark data and emit isolated runtime inputs."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BASE = ROOT / '.tmp/quality85-corpus'
DATA = BASE / 'files'
MANIFEST = ROOT / 'benchmarks/quality85/contract/corpus-manifest.json'


def main():
    manifest = json.loads(MANIFEST.read_text())
    DATA.mkdir(parents=True, exist_ok=True)
    for item in manifest['files']:
        relative = Path(item['path'])
        assert not relative.is_absolute() and '..' not in relative.parts
        source = Path(manifest['root']) / relative
        raw = source.read_bytes()
        assert len(raw) == item['bytes'] and hashlib.sha256(raw).hexdigest() == item['sha256'], str(source)
        destination = DATA / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            assert destination.read_bytes() == raw
        else:
            destination.write_bytes(raw)
            destination.chmod(0o444)
    assert sorted(str(p.relative_to(DATA)) for p in DATA.rglob('*') if p.is_file()) == sorted(i['path'] for i in manifest['files'])
    policy = BASE / 'source-manifest.json'
    policy.write_text(json.dumps({'version': 1, 'files': [str(DATA / i['path']) for i in manifest['files']]}, indent=2)+'\n')
    config = {
        'host_id': 'quality85-corpus', 'bind': '127.0.0.1:19432', 'root': str(DATA),
        'roots': {'corpus': [str(DATA)]}, 'peers': [], 'index_path': str(BASE / 'index.sqlite3'),
        'search_job_store_root': str(BASE / 'jobs'),
        'gptadmin_topology_url': None, 'gptadmin_token_env': None, 'peer_auth_token_env': None,
        'remote_index_source': None, 'remote_index_store': None,
        'ocr': {'enabled': False}, 'stt': {'enabled': False},
        'limits': {'full_rebuild_min_interval_ms': 86400000, 'max_response_bytes': 65536,
                   'index_activity': {'source_manifest': str(policy)}},
        'exclude_globs': ['**/.git/**'],
    }
    (BASE / 'config.json').write_text(json.dumps(config, indent=2)+'\n')
    receipt = {'manifest_sha256': hashlib.sha256(MANIFEST.read_bytes()).hexdigest(),
               'canonical_entries_sha256': manifest['canonical_entries_sha256'],
               'file_count': len(manifest['files']), 'bytes': sum(i['bytes'] for i in manifest['files']),
               'fixture': str(DATA), 'grepmesh_endpoint': 'http://127.0.0.1:19432/mcp',
               'xerj_prefix': 'quality85-oct29-r1'}
    (BASE / 'prepared.json').write_text(json.dumps(receipt, indent=2)+'\n')
    print(json.dumps(receipt))


if __name__ == '__main__':
    main()
