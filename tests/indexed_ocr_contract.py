"""Run under the GrepMesh test cgroup; real provider is explicitly opt-in."""
import base64
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.request


def wait_for(check, seconds=25):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(.25)
    raise AssertionError(f'timed out: {check}')


def run(folder, provider):
    root = folder / 'sources'
    root.mkdir()
    db = folder / 'index.sqlite'
    log = folder / 'server.log'
    config = folder / 'config.json'
    with socket.socket() as port_socket:
        port_socket.bind(('127.0.0.1', 0))
        address = '127.0.0.1:%d' % port_socket.getsockname()[1]
    config.write_text(json.dumps(dict(host_id='isolated', bind=address, root=str(root),
        roots={'projects': [str(root)]}, index_path=str(db), search_job_store_root=str(folder),
        limits=dict(full_rebuild_min_free_percent=0,
            index_activity=dict(background_io_pressure_path=str(folder / 'test-io.pressure'))),
        ocr=dict(enabled=True, backend='mesh'), stt=dict(enabled=False))))

    def start():
        with log.open('a') as out:
            return subprocess.Popen([os.getenv('GREPMESH_BINARY', 'target/debug/grepmesh-mcp'),
                '--config', config], stdout=out, stderr=out, env=dict(os.environ,
                RUST_LOG='info', GREPMESH_MESH_CORE_SOCKET=str(provider or folder / 'core.sock')))

    def rows(table):
        try:
            with sqlite3.connect(f'file:{db}?mode=ro', uri=True) as conn:
                return conn.execute(f'SELECT * FROM {table} LIMIT 5').fetchall()
        except sqlite3.Error as error:
            return str(error)

    def indexed(path):
        docs = rows('grepmesh_documents')
        return dict(docs).get(str(path)) if isinstance(docs, list) else None

    def search(word, path):
        request = dict(jsonrpc='2.0', id=1, method='tools/call', params=dict(name='search_text',
            arguments=dict(query=word, hosts='*', limit=10, wait_ms=5000)))
        req = urllib.request.Request(f'http://{address}/mcp', data=json.dumps(request).encode(),
            headers={'Content-Type':'application/json','Accept':'application/json, text/event-stream',
                     'Mcp-Method':'tools/call', 'Mcp-Name':'search_text','MCP-Protocol-Version':'2026-07-28'})
        with urllib.request.urlopen(req, timeout=10) as response:
            result = json.load(response)
        value = json.loads(result['result']['content'][0]['text'])
        print('RPC', word, value['results'], flush=True)
        assert any(hit['path'] == str(path) and word in hit['data'].upper() for hit in value['results'])

    def receive():
        conn, _ = listener.accept()
        conn.settimeout(4)
        with conn.makefile('rb') as stream:
            assert stream.readline().startswith(b'POST /v1/task/run ')
            headers = {}
            while line := stream.readline().strip():
                key, value = line.split(b':', 1)
                headers[key.lower()] = value.strip()
            body = json.loads(stream.read(int(headers[b'content-length'])))
        return conn, base64.b64decode(body['input_base64'])

    image = root / 'sample.png'
    if provider:
        from PIL import Image, ImageDraw, ImageFont
        from reportlab.pdfgen import canvas
        from reportlab.lib.utils import ImageReader

        def render(word):
            page = Image.new('RGB', (1100, 300), 'white')
            font = ImageFont.truetype('DejaVuSans.ttf', 105)
            ImageDraw.Draw(page).text((90, 75), word, font=font, fill='black')
            return page
        render('SUNFLOWER').save(image)
    else:
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(str(folder / 'core.sock'))
        listener.listen(4)
        listener.settimeout(20)
        image.write_bytes(b'crash input')
    proc = start()
    try:
        if provider:
            print('image', wait_for(lambda: indexed(image), 45), flush=True)
            search('SUNFLOWER', image)
            pdf = folder / 'pages.pdf'
            writer = canvas.Canvas(str(pdf), pagesize=(1100, 300))
            for word in ('LANTERN', 'BRIDGE'):
                writer.drawImage(ImageReader(render(word)), 0, 0, width=1100, height=300)
                writer.showPage()
            writer.save()
            pdf = pdf.rename(root / pdf.name)
            body = wait_for(lambda: indexed(pdf), 45).upper()
            print('pdf', repr(body), flush=True)
            assert body.index('LANTERN') < body.index('BRIDGE')
            for word in ('LANTERN', 'BRIDGE'):
                search(word, pdf)
        else:
            conn, data = receive()
            assert data == b'crash input'
            proc.kill()
            proc.wait()
            conn.close()
            other = root / 'second.png'
            proc = start()
            def listening():
                with socket.socket() as probe:
                    return probe.connect_ex(('127.0.0.1', int(address.split(':')[1]))) == 0
            wait_for(listening, 10)
            time.sleep(2)
            other.write_bytes(b'dropped response')
            conn, data = receive()
            conn.close()
            assert data == b'dropped response', f'replayed after crash: {data!r}'
            third = root / 'third.png'
            third.write_bytes(b'new input')
            conn, data = receive()
            assert data == b'new input', f'unexpected replay: {data!r}'
            with sqlite3.connect(db) as conn_db:
                conn_db.execute("CREATE TRIGGER fail_write BEFORE INSERT ON grepmesh_extraction_cache BEGIN SELECT RAISE(ABORT,'controlled write failure'); END")
            reply = json.dumps(dict(status='completed', result_base64=base64.b64encode(b'QUARTZ').decode())).encode()
            with conn:
                conn.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: ' + str(len(reply)).encode() + b'\r\n\r\n' + reply)
            wait_for(lambda: 'controlled write failure' in log.read_text())
            proc.kill()
            proc.wait()
            with sqlite3.connect(db) as conn_db:
                conn_db.execute('DROP TRIGGER fail_write')
            proc = start()
            wait_for(lambda: indexed(third), 10)
            search('QUARTZ', third)
            listener.settimeout(65)
            try:
                conn, _ = listener.accept()
            except socket.timeout:
                assert proc.poll() is None
                assert len(rows('grepmesh_pending_ocr')) == len(rows('grepmesh_ocr_holds')) == 2
                print('no replay after crash, restart and cooldown')
            else:
                conn.close()
                raise AssertionError('replayed after cooldown')
    finally:
        proc.kill()
        proc.wait()
        for table in ('grepmesh_documents', 'grepmesh_pending_ocr', 'grepmesh_ocr_holds'):
            print(table, rows(table))
        print(log.read_text()[-3000:])
        if not provider:
            listener.close()


if __name__ == '__main__':
    with tempfile.TemporaryDirectory(dir=Path.home(), prefix='gm-check-') as name:
        run(Path(name), os.getenv('QA_OCR_PROVIDER'))
