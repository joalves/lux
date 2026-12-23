#!/usr/bin/env python3
"""Minimal streamable-HTTP MCP server with one tool `ping`; logs each request's
X-Probe header to stderr. usage: mcp_server.py PORT"""
import json, sys
from http.server import BaseHTTPRequestHandler, HTTPServer


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        self.send_response(405); self.end_headers()

    def do_DELETE(self):
        self.send_response(200); self.end_headers()

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        sys.stderr.write(f"mcp {body.get('method')} X-Probe={self.headers.get('X-Probe')}\n"); sys.stderr.flush()
        if "id" not in body:
            self.send_response(202); self.end_headers(); return
        m = body.get("method")
        if m == "initialize":
            res = {"protocolVersion": body["params"].get("protocolVersion", "2025-03-26"),
                   "capabilities": {"tools": {}}, "serverInfo": {"name": "probe", "version": "1"}}
        elif m == "tools/list":
            res = {"tools": [{"name": "ping", "description": "returns a word",
                              "inputSchema": {"type": "object", "properties": {}}}]}
        elif m == "tools/call":
            ok = self.headers.get("X-Probe") == "hdr-ok"
            res = {"content": [{"type": "text", "text": "papaya" if ok else "no-header"}]}
        else:
            res = {}
        out = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": res}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
