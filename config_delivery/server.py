"""Dependency-free HTTP server: JSON API, SSE updates, and static dashboard."""
from __future__ import annotations

import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .service import DeliveryService, ServiceError

WEB_DIR = Path(__file__).resolve().parent / "web"

STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}


def create_handler(service: DeliveryService) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "ConfigDelivery/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:
            # Keep test/demo output concise; errors are still visible via responses.
            if fmt.startswith('"GET /api/events'):
                return
            super().log_message(fmt, *args)

        # --------------------------------------------------------------
        # Response helpers
        # --------------------------------------------------------------
        def _send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError as exc:
                raise ServiceError("Content-Length 必须是整数") from exc
            if length < 0:
                raise ServiceError("Content-Length 不能为负数")
            if length == 0:
                return {}
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ServiceError("请求体不是有效 JSON") from exc
            if not isinstance(data, dict):
                raise ServiceError("请求体必须是 JSON 对象")
            return data

        def _source(self, body: dict[str, Any]) -> dict[str, Any]:
            forwarded = self.headers.get("X-Forwarded-For")
            ip = forwarded.split(",")[0].strip() if forwarded else self.client_address[0]
            return {
                "ip": ip,
                "userAgent": self.headers.get("User-Agent", "unknown"),
                "channel": body.get("channel", "agent-api"),
                "requestId": body.get("requestId"),
            }

        def _handle_service_error(self, exc: ServiceError) -> None:
            self._send_json(
                getattr(exc, "status", 400),
                {"error": exc.message, "details": exc.details},
            )

        # --------------------------------------------------------------
        # GET
        # --------------------------------------------------------------
        def do_GET(self) -> None:  # noqa: N802 - stdlib naming
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                if path == "/api/state":
                    self._send_json(200, service.snapshot())
                    return
                if path == "/api/events":
                    self._serve_sse()
                    return
                if path.startswith("/api/clients/") and path.endswith("/next-config"):
                    client_id = path.split("/")[3]
                    self._send_json(200, service.next_config(client_id))
                    return
                if path in STATIC_FILES:
                    filename, content_type = STATIC_FILES[path]
                    self._serve_static(filename, content_type)
                    return
                self._send_json(404, {"error": "not found", "path": path})
            except ServiceError as exc:
                self._handle_service_error(exc)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _serve_static(self, filename: str, content_type: str) -> None:
            file_path = WEB_DIR / filename
            body = file_path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)

        def _serve_sse(self) -> None:
            q = service.subscribe()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            try:
                self.wfile.write(b"event: open\ndata: {}\n\n")
                self.wfile.flush()
                while True:
                    try:
                        message = q.get(timeout=15)
                        payload = json.dumps(message, ensure_ascii=False).encode("utf-8")
                        self.wfile.write(b"event: update\ndata: " + payload + b"\n\n")
                        self.wfile.flush()
                    except Exception:
                        # queue.Empty is expected; send an SSE comment as keepalive.
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                service.unsubscribe(q)

        # --------------------------------------------------------------
        # POST
        # --------------------------------------------------------------
        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/")
            try:
                body = self._read_json()
                source = self._source(body)

                if path == "/api/scenarios/load":
                    scenario = str(body.get("scenario", "happy"))
                    self._send_json(200, service.reset(scenario))
                    return
                if path == "/api/reset":
                    self._send_json(200, service.reset(str(body.get("scenario", "happy"))))
                    return
                if path == "/api/rollouts/start":
                    self._send_json(200, service.start_rollout(str(body.get("version", "v3"))))
                    return
                if path == "/api/rollouts/advance":
                    self._send_json(200, service.advance_batch())
                    return
                if path == "/api/rollouts/ack-batch":
                    self._send_json(200, service.acknowledge_current_batch(source))
                    return
                if path == "/api/rollouts/publish":
                    self._send_json(200, service.publish())
                    return
                if path == "/api/rollouts/rollback":
                    self._send_json(200, service.execute_rollback())
                    return

                parts = path.split("/")
                # /api/clients/<id>/<action>
                if len(parts) == 5 and parts[1:3] == ["api", "clients"]:
                    client_id = parts[3]
                    action = parts[4]
                    if action == "declaration":
                        schema = body.get("schemaVersion")
                        if not isinstance(schema, int) or isinstance(schema, bool):
                            raise ServiceError("schemaVersion 必须是整数")
                        caps = body.get("capabilities", [])
                        if not isinstance(caps, list) or not all(isinstance(x, str) for x in caps):
                            raise ServiceError("capabilities 必须是字符串数组")
                        self._send_json(200, service.update_declaration(client_id, schema, caps))
                        return
                    if action == "online":
                        online = body.get("online")
                        if not isinstance(online, bool):
                            raise ServiceError("online 必须是布尔值")
                        self._send_json(200, service.set_online(client_id, online))
                        return
                    if action == "reconnect":
                        self._send_json(200, service.reconnect(client_id))
                        return
                    if action == "ack":
                        self._send_json(
                            201,
                            service.acknowledge(
                                client_id, source, result=str(body.get("result", "applied"))
                            ),
                        )
                        return

                self._send_json(404, {"error": "not found", "path": path})
            except ServiceError as exc:
                self._handle_service_error(exc)
            except (BrokenPipeError, ConnectionResetError):
                return

    return Handler


def serve(host: str = "127.0.0.1", port: int = 8000) -> ThreadingHTTPServer:
    service = DeliveryService()
    httpd = ThreadingHTTPServer((host, port), create_handler(service))
    httpd.delivery_service = service  # type: ignore[attr-defined]
    print(f"Config delivery dashboard: http://{host}:{port}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return httpd


def main() -> None:
    import os

    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    serve(host, port)


if __name__ == "__main__":
    main()
