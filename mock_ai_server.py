#!/usr/bin/env python3
"""Mock AI Service for seekdb ai_function mysqltest (listens on 0.0.0.0:8000).

Covers the endpoints used by tools/deploy/mysql_test/test_suite/ai_function:
  - OpenAI-compatible : /compatible-mode/v1/chat/completions , /compatible-mode/v1/embeddings
  - SiliconFlow rerank: /v1/rerank
  - Ollama native     : /api/generate , /api/embed
"""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DIM = 768


def make_embedding(seed, index):
    vec = [0.0] * DIM
    vec[0] = float(index + 1)
    vec[1] = float(seed % 97) / 100.0
    return vec


class MockAIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        return

    def _send(self, obj, code=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/v1/models":
            self._send({"object": "list", "data": [{"id": "mock-model", "object": "model"}]})
        else:
            self._send({"status": "ok"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        try:
            req = json.loads(raw or b"{}")
        except Exception:
            req = {}
        path = self.path
        try:
            with open("/tmp/mock_ai_req.log", "a", encoding="utf-8") as f:
                f.write("%s %s\n" % (path, raw.decode("utf-8", "replace")[:300]))
        except Exception:
            pass

        if path.endswith("/chat/completions"):
            # OpenAI-compatible completion -> {"choices":[{"message":{"content":...}}]}
            self._send({
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": "Mock response from AI service."}
                }],
                "model": req.get("model", "mock"),
            })
        elif path.endswith("/embeddings"):
            # OpenAI-compatible embeddings -> {"data":[{"index":i,"embedding":[...]}]}
            inputs = req.get("input", "")
            if not isinstance(inputs, list):
                inputs = [inputs]
            data = [{
                "object": "embedding",
                "index": i,
                "embedding": make_embedding(abs(hash(str(text))) , i),
            } for i, text in enumerate(inputs)]
            self._send({"object": "list", "data": data, "model": req.get("model", "mock")})
        elif path.endswith("/rerank"):
            # SiliconFlow rerank -> {"results":[{"index":i,"relevance_score":x}]}
            documents = req.get("documents", [])
            if not isinstance(documents, list):
                documents = [documents]
            results = [{
                "index": i,
                "relevance_score": round(1.0 - i * 0.01, 6),
                "document": (doc if isinstance(doc, str) else str(doc)),
            } for i, doc in enumerate(documents)]
            self._send({"results": results, "model": req.get("model", "mock")})
        elif path.endswith("/api/generate"):
            # Ollama native completion -> {"response": "..."}
            self._send({"model": req.get("model", "mock"),
                        "response": "Mock response from Ollama.",
                        "done": True})
        elif path.endswith("/api/embed"):
            # Ollama native embedding -> {"embeddings": [[...]]}
            inputs = req.get("input", "")
            if not isinstance(inputs, list):
                inputs = [inputs]
            embeddings = [make_embedding(abs(hash(str(text))), i) for i, text in enumerate(inputs)]
            self._send({"model": req.get("model", "mock"), "embeddings": embeddings})
        else:
            self._send({"error": "unknown path: %s" % path}, 404)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), MockAIHandler)
    print("Mock AI Service listening on 0.0.0.0:8000")
    server.serve_forever()
