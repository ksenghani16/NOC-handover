"""Tiny HTTP server (standard library only). Every JSON document carries handover_ref."""
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .config import HANDOVER_REF

STATIC = os.path.join(os.path.dirname(__file__), "static")


def envelope(obj):
    """Put handover_ref at the top level of whatever we return."""
    body = dict(obj) if isinstance(obj, dict) else {"items": obj}
    body = {"handover_ref": HANDOVER_REF, **body}
    body["handover_ref"] = HANDOVER_REF
    return body


def make_handler(report):
    incidents = report["incidents"]
    detail = report["cell_detail"]

    class Handler(BaseHTTPRequestHandler):
        server_version = "noc/1.0"

        def log_message(self, fmt, *args):
            pass

        def _json(self, status, obj):
            data = json.dumps(envelope(obj), separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        def _page(self):
            with open(os.path.join(STATIC, "index.html"), "rb") as f:
                data = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        def do_GET(self):
            try:
                self._route()
            except Exception as exc:                       # never answer with a non-JSON error
                self._json(500, {"error": "internal error", "detail": str(exc)})

        do_HEAD = do_GET

        def _method_not_allowed(self):
            self._json(405, {"error": "method not allowed"})

        do_POST = do_PUT = do_DELETE = do_PATCH = _method_not_allowed

        def _route(self):
            u = urlparse(self.path)
            path, q = u.path.rstrip("/") or "/", parse_qs(u.query)
            if path in ("/", "/index.html"):
                return self._page()
            if path == "/api/health":
                return self._json(200, {"status": "ok"})
            if path == "/api/summary":
                return self._json(200, {k: report[k] for k in
                                        ("feed", "ingest", "dictionary_check", "answers", "down_per_slot",
                                         "traffic_gb_per_slot", "maintenance_check", "config")})
            if path == "/api/answers":
                return self._json(200, report["answers"])
            if path == "/api/incidents":
                items = incidents
                planned = (q.get("planned") or [None])[0]
                if planned in ("true", "false"):
                    items = [i for i in items if i["planned"] == (planned == "true")]
                site = (q.get("site") or [None])[0]
                if site:
                    items = [i for i in items if i["site_id"] == site]
                return self._json(200, {"count": len(items), "incidents": items})
            if path == "/api/sleeping":
                return self._json(200, {"count": len(report["sleeping"]), "sleeping": report["sleeping"]})
            if path == "/api/heatmap":
                return self._json(200, {"feed": report["feed"], **report["heatmap"]})
            m = re.fullmatch(r"/api/cell/([A-Za-z0-9\-]+)", path)
            if m:
                cid = m.group(1)
                if cid not in detail:
                    return self._json(404, {"error": "unknown cell", "cell_id": cid})
                return self._json(200, {"cell_id": cid, **detail[cid]})
            return self._json(404, {"error": "not found", "path": path})

    return Handler


def serve(report, host="127.0.0.1", port=8000):
    httpd = ThreadingHTTPServer((host, port), make_handler(report))
    print("Console: http://%s:%d/   (Ctrl+C to stop)" % (host, port))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
