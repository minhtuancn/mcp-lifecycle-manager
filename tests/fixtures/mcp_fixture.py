#!/usr/bin/env python3
"""Minimal MCP Streamable HTTP server used by the integration tests.

It speaks enough of the protocol (initialize, tools/list, tools/call, DELETE)
to exercise the lifecycle manager as a real, separate backend process. Only
the Python standard library is used so CI needs no extra packages.
"""

import argparse
import json
import os
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PROTOCOL = "2025-03-26"
TOOLS = [
    {"name": name, "description": text, "inputSchema": {"type": "object"}}
    for name, text in [
        ("echo", "Return the given text"),
        ("stream", "Stream two SSE events one second apart"),
        ("hang", "Never answer"),
        ("crash", "Answer, then exit the process"),
        ("pid", "Return backend and helper process IDs"),
    ]
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--startup-delay", type=float, default=0.0)
    parser.add_argument("--helper", action="store_true",
                        help="spawn a long-lived helper process, as npx-style launchers do")
    args = parser.parse_args()

    helper = None
    if args.helper:
        helper = subprocess.Popen(["/bin/sleep", "3600"])
    time.sleep(args.startup_delay)
    sessions = set()
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply_json(self, status, payload, session=None):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if session:
                self.send_header("Mcp-Session-Id", session)
            self.end_headers()
            self.wfile.write(body)

        def empty(self, status):
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def known_session(self):
            sid = self.headers.get("Mcp-Session-Id")
            with lock:
                return sid if sid in sessions else None

        def do_DELETE(self):
            sid = self.known_session()
            if not sid:
                return self.empty(404)
            with lock:
                sessions.discard(sid)
            self.empty(200)

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            try:
                message = json.loads(self.rfile.read(length) or b"{}")
            except json.JSONDecodeError:
                return self.empty(400)
            method = message.get("method")
            rid = message.get("id")
            if method == "initialize":
                sid = uuid.uuid4().hex
                with lock:
                    sessions.add(sid)
                return self.reply_json(200, {"jsonrpc": "2.0", "id": rid, "result": {
                    "protocolVersion": PROTOCOL,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "lcm-fixture", "version": "1"},
                }}, sid)
            sid = self.known_session()
            if not sid:
                return self.empty(404)
            if rid is None:
                return self.empty(202)
            if method == "tools/list":
                return self.reply_json(200, {"jsonrpc": "2.0", "id": rid, "result": {"tools": TOOLS}}, sid)
            if method != "tools/call":
                return self.reply_json(200, {"jsonrpc": "2.0", "id": rid,
                                             "error": {"code": -32601, "message": "unknown method"}}, sid)
            name = message.get("params", {}).get("name")
            arguments = message.get("params", {}).get("arguments", {})
            if name == "hang":
                time.sleep(3600)
                return None
            if name == "stream":
                return self.stream(rid, sid)
            if name == "crash":
                threading.Timer(0.2, lambda: os._exit(3)).start()
                text = "exiting"
            elif name == "pid":
                text = json.dumps({"pid": os.getpid(), "helper": helper.pid if helper else None})
            else:
                text = str(arguments.get("text", ""))
            return self.reply_json(200, {"jsonrpc": "2.0", "id": rid, "result": {
                "content": [{"type": "text", "text": text}]}}, sid)

        def stream(self, rid, sid):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Mcp-Session-Id", sid)
            self.end_headers()
            progress = {"jsonrpc": "2.0", "method": "notifications/progress",
                        "params": {"progressToken": rid, "progress": 1, "total": 2}}
            self.wfile.write(f"event: message\ndata: {json.dumps(progress)}\n\n".encode())
            self.wfile.flush()
            time.sleep(1.0)
            final = {"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "done"}]}}
            self.wfile.write(f"event: message\ndata: {json.dumps(final)}\n\n".encode())
            self.wfile.flush()
            self.close_connection = True

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.daemon_threads = True
    server.serve_forever()


if __name__ == "__main__":
    main()
