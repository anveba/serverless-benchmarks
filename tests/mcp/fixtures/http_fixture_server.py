# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Serve a packaged AWS MCP fixture over HTTP/1.1 keep-alive (like a Lambda Function URL)."""

import http.server
import sys
import uuid


class Ctx:
    """Minimal AWS Lambda context stub."""

    def __init__(self):
        self.aws_request_id = str(uuid.uuid4())


def main() -> None:
    """Bind on an ephemeral localhost port, print it, and serve POST requests."""
    sys.path.insert(0, sys.argv[1])
    import handler

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            headers = {k.lower(): v for k, v in self.headers.items()}
            out = handler.handler({"body": body.decode(), "headers": headers}, Ctx())
            payload = out["body"].encode()
            self.send_response(out["statusCode"])
            for key, value in out.get("headers", {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    print(server.server_address[1], flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
