#!/usr/bin/env python3
"""Exercise the installed CLI boundary; GREPMESH_BINARY selects the candidate."""
import json
import base64
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import wave
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class MeshOcrContract(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="grepmesh-contract-", dir=pathlib.Path.home())
        self.root = pathlib.Path(self.tmp.name).resolve()
        self.binary = os.environ.get("GREPMESH_BINARY", "target/debug/grepmesh-mcp")

    def tearDown(self):
        self.tmp.cleanup()

    def export(self, filename, content, ocr, socket_path=None, stt=None, extra_env=None):
        source = self.root / filename
        source.write_bytes(content)
        config = self.root / "config.json"
        config.write_text(json.dumps({"host_id": "isolated", "root": str(self.root),
                                      "roots": {"projects": [str(self.root)]},
                                      "ocr": ocr, "stt": stt or {"enabled": False}}))
        env = os.environ.copy()
        env.pop("GREPMESH_MESH_CORE_SOCKET", None)
        env.update(extra_env or {})
        if socket_path:
            env["GREPMESH_MESH_CORE_SOCKET"] = str(socket_path)
        return subprocess.run([self.binary, "--config", str(config), "--cloud-export", "-"],
                              input=json.dumps(str(source)) + "\n", text=True,
                              capture_output=True, env=env, timeout=15)

    def test_unknown_after_dispatch_never_falls_back(self):
        socket_path = self.root / "mesh.sock"
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(str(socket_path))
        listener.listen(1)
        def drop_after_request():
            connection, _ = listener.accept()
            with connection:
                data = b""
                while b"\r\n\r\n" not in data:
                    data += connection.recv(4096)
                head, body = data.split(b"\r\n\r\n", 1)
                length = int(next(line.split(b":", 1)[1] for line in head.split(b"\r\n")
                                  if line.lower().startswith(b"content-length:")))
                while len(body) < length:
                    body += connection.recv(4096)
            listener.close()
        worker = threading.Thread(target=drop_after_request, daemon=True)
        worker.start()
        result = self.export("fixture.png", b"isolated image bytes", {"enabled": True,
                             "backend": "mesh", "det_model": "/missing/det"}, socket_path)
        worker.join(timeout=3)
        self.assertFalse(worker.is_alive(), "candidate did not submit the OCR task")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("mesh-core OCR outcome unknown", result.stderr)

    def test_pdf_uses_mesh_task_and_preserves_page_order(self):
        # A two-page PDF with sparse embedded text forces the public OCR path.
        objects = [b'<< /Type /Catalog /Pages 2 0 R >>',
                   b'<< /Type /Pages /Kids [3 0 R 4 0 R] /Count 2 >>',
                   b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Contents 5 0 R /Resources << /Font << /F1 6 0 R >> >> >>',
                   b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Contents 5 0 R /Resources << /Font << /F1 6 0 R >> >> >>',
                   b'<< /Length 35 >>\nstream\nBT /F1 12 Tf 10 100 Td (x) Tj ET\nendstream',
                   b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>']
        pdf = b'%PDF-1.4\n%\x80\x81\x82\x83\n'
        offsets = []
        for i, obj in enumerate(objects, 1):
            offsets.append(len(pdf))
            pdf += f'{i} 0 obj\n'.encode() + obj + b'\nendobj\n'
        xref = len(pdf)
        pdf += b'xref\n0 7\n0000000000 65535 f \n'
        pdf += b''.join(f'{offset:010d} 00000 n \n'.encode() for offset in offsets)
        pdf += f'trailer\n<< /Size 7 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n'.encode()
        socket_path = self.root / "pdf.sock"
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(str(socket_path))
        listener.listen(1)
        listener.settimeout(4)
        received = []
        def respond():
            try:
                connection, _ = listener.accept()
                with connection:
                    data = b""
                    while b"\r\n\r\n" not in data:
                        data += connection.recv(4096)
                    head, body = data.split(b"\r\n\r\n", 1)
                    length = int(next(line.split(b":", 1)[1] for line in head.split(b"\r\n")
                                      if line.lower().startswith(b"content-length:")))
                    while len(body) < length:
                        body += connection.recv(4096)
                    received.append(json.loads(body))
                    payload = json.dumps({"status": "completed", "result_base64":
                                          base64.b64encode(b'PAGE ONE\nPAGE TWO').decode()}).encode()
                    connection.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: ' + str(len(payload)).encode()
                                       + b'\r\nConnection: close\r\n\r\n' + payload)
            except TimeoutError:
                pass
            finally:
                listener.close()
        worker = threading.Thread(target=respond, daemon=True)
        worker.start()
        result = self.export("fixture.pdf", pdf, {"enabled": True, "backend": "mesh"}, socket_path)
        worker.join(timeout=5)
        self.assertTrue(received, f"PDF OCR did not submit to mesh-core: {result.stderr} {result.stdout}")
        self.assertEqual(base64.b64decode(received[0]["input_base64"]), pdf)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(result.stdout.index("PAGE ONE"), result.stdout.index("PAGE TWO"))

    def test_standalone_text_export_without_mesh(self):
        result = self.export("fixture.txt", b"standalone search content", {"enabled": False})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("standalone search content", result.stdout)

    def test_unavailable_socket_falls_back_to_configured_peer(self):
        calls = []
        class Peer(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                tool = request["params"]["name"]
                calls.append(tool)
                if tool == "compute_status":
                    data = {"host_id": "fixture", "backend": "cuda", "gpu_uuid": "fixture-gpu",
                            "gpu_name": "fixture GPU", "compute_capability": "8.6",
                            "gpu_free_bytes": 4 * 1024**3, "gpu_utilization_percent": 0,
                            "busy_count": 0, "admission": "available", "observed_at": int(time.time()),
                            "performance_score": 100, "utilization_percent": 0}
                else:
                    data = {"text": "independent peer result", "host_id": "fixture",
                            "backend": "cuda", "gpu_uuid": "fixture-gpu"}
                payload = json.dumps({"jsonrpc": "2.0", "id": request.get("id"), "result": {
                    "content": [{"type": "text", "text": json.dumps(data)}], "isError": False}}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            def log_message(self, *_):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Peer)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        url = f"http://127.0.0.1:{server.server_port}/mcp"
        try:
            result = self.export("fixture.png", b"fixture bytes", {"enabled": True,
                "backend": "mesh", "mesh_peers": [{"host_id": "fixture", "local_url": url,
                "routable_url": url}]}, self.root / "absent.sock")
        finally:
            server.shutdown()
            server.server_close()
            worker.join()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("independent peer result", result.stdout)
        self.assertIn("ocr_extract", calls)

    def test_standalone_http_stt_without_mesh(self):
        calls = []
        class Whisper(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                calls.append((self.path, self.headers.get("Authorization"), body))
                payload = b'{"text":"standalone transcript"}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            def log_message(self, *_):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Whisper)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        audio = self.root / "input.wav"
        with wave.open(str(audio), "wb") as w:
            w.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
            w.writeframes(b"\0\0" * 1600)
        try:
            result = self.export("fixture.wav", audio.read_bytes(), {"enabled": False}, stt={
                "enabled": True, "backend": "remote", "remote_base_url": f"http://127.0.0.1:{server.server_port}",
                "api_key_env": "GREPMESH_TEST_STT_KEY"}, extra_env={"GREPMESH_TEST_STT_KEY": "fixture"})
        finally:
            server.shutdown()
            server.server_close()
            worker.join()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("standalone transcript", result.stdout)
        self.assertEqual(calls[0][:2], ("/v1/audio/transcriptions", "Bearer fixture"))
        self.assertIn(b'whisper-1', calls[0][2])


if __name__ == "__main__":
    unittest.main()
