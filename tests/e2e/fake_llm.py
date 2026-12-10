"""Fake LLM OpenAI-compatible untuk E2E kontrak (dijalankan worker ai-queue-worker yang dipin).

Perilaku diatur penanda di pesan (system + user):
  ROLE:<nama>     di system prompt → isi jawaban per peran (lihat `answer`)
  REDFIRST        di input run      → builder menulis diff yang membuat tes merah; technician memperbaiki
  SLOWONCE:<n>    di input run      → panggilan pertama untuk prompt itu tidur n detik (mengabaikan putus koneksi)
  BIG             di input run      → jawaban 40 KB (lebih dari INLINE_MAX orkestrator)

`GET /stats` = {"calls": [{"t": epoch, "role": ..., "key": sha256 prompt, "user": 4000 char awal}]}.
Jalankan: python fake_llm.py <port>
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def diff(content: str) -> str:
    return ("diff --git a/feature.txt b/feature.txt\nnew file mode 100644\n--- /dev/null\n+++ b/feature.txt\n"
            f"@@ -0,0 +1 @@\n+{content}\n")


GOOD, BAD = diff("ok"), diff("salah")
calls: list[dict] = []
lock = threading.Lock()


def answer(role: str, user: str) -> str:
    if role == "builder":
        return BAD if "REDFIRST" in user else GOOD
    if role == "technician":
        return GOOD
    if "BIG" in user:
        return "x" * 40_000
    return f"{role}: ok"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args: object) -> None:
        pass

    def _send(self, code: int, body: object) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):  # klien sudah memutus (job dibatalkan)
            pass

    def do_GET(self) -> None:
        if self.path == "/health":
            return self._send(200, {"status": "ok"})
        if self.path == "/stats":
            with lock:
                return self._send(200, {"calls": list(calls)})
        if self.path == "/slots":
            return self._send(200, [{"id": 0, "is_processing": False}])
        return self._send(404, {})

    def do_POST(self) -> None:
        if self.path != "/v1/chat/completions":
            return self._send(404, {})
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        system = " ".join(m["content"] for m in body["messages"] if m["role"] == "system")
        user = body["messages"][-1]["content"]
        role = (re.search(r"ROLE:(\w+)", system) or re.search(r"ROLE:(\w+)", user) or [None, "?"])[1]
        key = hashlib.sha256(user.encode()).hexdigest()
        with lock:
            n = sum(1 for c in calls if c["key"] == key) + 1
            calls.append({"t": time.time(), "role": role, "key": key, "user": user[:4000]})
        slow = re.search(r"SLOWONCE:(\d+)", user)
        if slow and n == 1:
            time.sleep(int(slow[1]))
        return self._send(200, {
            "model": body.get("model", "fake"),
            "choices": [{"message": {"role": "assistant", "content": answer(role, user)}, "finish_reason": "stop"}],
            "usage": {"total_tokens": 7},
        })


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
