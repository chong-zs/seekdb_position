from http.server import HTTPServer, BaseHTTPRequestHandler
import json

class MockAIHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/v1/models":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"data": [{"id": "mock-model"}]}).encode())

    def do_POST(self):
        if self.path == "/v1/chat/completions":
            content_length = int(self.headers.get("Content-Length", 0))
            self.rfile.read(content_length)  # 读取但不解析请求体
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            response = {
                "choices": [{
                    "message": {"role": "assistant", "content": "Mock response from AI service."}
                }]
            }
            self.wfile.write(json.dumps(response).encode())

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8000), MockAIHandler)
    print("Mock AI Service listening on 0.0.0.0:8000")
    server.serve_forever()