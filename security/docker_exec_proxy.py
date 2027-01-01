"""Strict allowlist Docker socket proxy for Airflow -> Spark CLI orchestration (Ticket B11 P2, hardened ACT-A03).

Eliminates direct `/var/run/docker.sock` exposure inside `panier-abandon-airflow`.
Allows ONLY inspect + non-privileged attached exec operations targeting the single container
named in `ALLOWED_CONTAINER` (default: `panier-abandon-spark-b3`), plus `/_ping` and `/version`.
Blocks (`HTTP 403 Forbidden`) every other container, image, volume, network, create,
delete, privileged exec, detached exec/start, non-upgraded exec/start, or host-level Docker API call,
and logs every ALLOW/DENY decision.

Security properties:
- Forces `Connection: close` and exact `Content-Length` framing on non-upgrade requests,
  eliminating HTTP keep-alive reuse bypass and HTTP request-pipelining smuggling.
- Rejects ambiguous requests carrying both `Content-Length` and `Transfer-Encoding`.
- Inspects JSON bodies case-insensitively (matching Go `encoding/json` semantics):
  - Rejects `Privileged: true` on `POST /containers/<allowed>/exec`.
  - Rejects `Detach: true` and missing `Connection: Upgrade` / `Upgrade: tcp` on
    `POST /exec/<id>/start`.
- For `POST /exec/<id>/start`, forwards ONLY the exact validated body bytes (never trailing
  pipelined bytes) and verifies an upstream `HTTP/1.1 101` response before opening
  bidirectional raw stream relaying; any non-101 upstream response closes immediately.
- Bounds tracked exec IDs and concurrent worker threads to prevent memory exhaustion.
"""

from __future__ import annotations

import json
import logging
import os
import re
import socket
import sys
import threading
from collections import deque

ALLOWED_CONTAINER = os.getenv("ALLOWED_CONTAINER", "panier-abandon-spark-b3").strip()
DOCKER_SOCK = os.getenv("DOCKER_SOCK_PATH", "/var/run/docker.sock")
LISTEN_HOST = os.getenv("PROXY_LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.getenv("PROXY_LISTEN_PORT", "2375"))
MAX_BODY_BYTES = 1024 * 1024  # 1 MiB ceiling for JSON control payloads
MAX_TRACKED_EXEC_IDS = 2048
MAX_CONCURRENT_CONNS = 64

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] docker-exec-proxy: %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("docker_exec_proxy")

_VER_PREFIX = r"(?:/v[0-9]+\.[0-9]+)?"
_SAFE_NAME = re.escape(ALLOWED_CONTAINER)
ALLOW_RULES: list[tuple[str, re.Pattern[str]]] = [
    ("GET", re.compile(rf"^{_VER_PREFIX}/_ping(\?.*)?$")),
    ("GET", re.compile(rf"^{_VER_PREFIX}/version(\?.*)?$")),
    ("GET", re.compile(rf"^{_VER_PREFIX}/containers/{_SAFE_NAME}/json(\?.*)?$")),
    ("POST", re.compile(rf"^{_VER_PREFIX}/containers/{_SAFE_NAME}/exec(\?.*)?$")),
]

_LOCK = threading.Lock()
_ALLOWED_CONTAINER_IDS: set[str] = set()
_ALLOWED_IMAGE_IDS: set[str] = set()
_ALLOWED_EXEC_IDS: set[str] = set()
_ALLOWED_EXEC_ORDER: deque[str] = deque()
_CONN_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_CONNS)

_EXEC_PATH_RE = re.compile(rf"^{_VER_PREFIX}/exec/([a-fA-F0-9]+)/(json|start)(\?.*)?$")
_CONT_BY_ID_RE = re.compile(rf"^{_VER_PREFIX}/containers/([a-fA-F0-9]{{12,64}})/(json|exec)(\?.*)?$")
_IMG_BY_ID_RE = re.compile(rf"^{_VER_PREFIX}/images/(?:sha256:)?([a-fA-F0-9]{{12,64}})/json(\?.*)?$")
_ID_JSON_RE = re.compile(rb'"Id"\s*:\s*"([a-fA-F0-9]{12,64})"')
_IMAGE_JSON_RE = re.compile(rb'"Image"\s*:\s*"sha256:([a-fA-F0-9]{64})"')


def is_request_allowed(method: str, path: str) -> bool:
    method_u = method.upper()
    m_exec = _EXEC_PATH_RE.match(path)
    if m_exec:
        exec_id = m_exec.group(1)
        action = m_exec.group(2)
        with _LOCK:
            ok = exec_id in _ALLOWED_EXEC_IDS
        return ok and ((method_u == "GET" and action == "json") or (method_u == "POST" and action == "start"))

    m_cid = _CONT_BY_ID_RE.match(path)
    if m_cid:
        cid = m_cid.group(1)
        action = m_cid.group(2)
        with _LOCK:
            ok = any(cid == full or full.startswith(cid) for full in _ALLOWED_CONTAINER_IDS)
        return ok and ((method_u == "GET" and action == "json") or (method_u == "POST" and action == "exec"))

    m_img = _IMG_BY_ID_RE.match(path)
    if m_img and method_u == "GET":
        iid = m_img.group(1)
        with _LOCK:
            return any(iid == full or full.startswith(iid) for full in _ALLOWED_IMAGE_IDS)

    for allow_method, pattern in ALLOW_RULES:
        if method_u == allow_method and pattern.match(path):
            return True
    return False


def _parse_headers(head_bytes: bytes) -> tuple[bytes, list[tuple[bytes, bytes]], dict[str, list[str]]]:
    lines = head_bytes.split(b"\r\n")
    req_line = lines[0]
    raw_headers: list[tuple[bytes, bytes]] = []
    hdr_map: dict[str, list[str]] = {}
    for line in lines[1:]:
        if b":" not in line:
            continue
        k_b, v_b = line.split(b":", 1)
        raw_headers.append((k_b, v_b))
        k_low = k_b.strip().decode("iso-8859-1", errors="replace").lower()
        v_str = v_b.strip().decode("iso-8859-1", errors="replace")
        hdr_map.setdefault(k_low, []).append(v_str)
    return req_line, raw_headers, hdr_map


def has_tcp_upgrade_headers(hdr_map: dict[str, list[str]]) -> bool:
    """Return True iff headers request HTTP TCP protocol upgrade (Connection: Upgrade + Upgrade: tcp)."""
    conn_tokens: set[str] = set()
    for v in hdr_map.get("connection", []):
        for tok in v.split(","):
            conn_tokens.add(tok.strip().lower())
    upgrade_tokens: set[str] = set()
    for v in hdr_map.get("upgrade", []):
        for tok in v.split(","):
            upgrade_tokens.add(tok.strip().lower())
    return ("upgrade" in conn_tokens) and ("tcp" in upgrade_tokens)


def validate_exec_create_body(body_bytes: bytes) -> tuple[bool, str]:
    """Validate `POST /containers/<allowed>/exec` JSON body (case-insensitive for Go JSON)."""
    try:
        payload = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False, "invalid JSON payload on exec create"
    if not isinstance(payload, dict):
        return False, "exec create payload must be a JSON object"
    norm = {str(k).lower(): v for k, v in payload.items()}
    if norm.get("privileged"):
        return False, "Privileged=true is forbidden on exec create"
    return True, "ok"


def validate_exec_start_request(hdr_map: dict[str, list[str]], body_bytes: bytes) -> tuple[bool, str]:
    """Validate `POST /exec/<id>/start`: must request TCP upgrade and attached mode (Detach=false)."""
    if not has_tcp_upgrade_headers(hdr_map):
        return False, "exec/start requires Connection: Upgrade and Upgrade: tcp headers"
    try:
        payload = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False, "invalid JSON payload on exec/start"
    if not isinstance(payload, dict):
        return False, "exec/start payload must be a JSON object"
    norm = {str(k).lower(): v for k, v in payload.items()}
    if norm.get("detach"):
        return False, "Detach=true is forbidden on exec/start (blocks keep-alive tunnel bypass)"
    return True, "ok"


def is_http_101_response(resp_head_bytes: bytes) -> bool:
    """Return True iff the upstream Docker response status line is HTTP 101 Switching Protocols / UPGRADED."""
    first_line = resp_head_bytes.split(b"\r\n", 1)[0]
    parts = first_line.split(b" ")
    return len(parts) >= 2 and parts[0].upper().startswith(b"HTTP/1.") and parts[1] == b"101"


def _send_forbidden(client_sock: socket.socket, method: str, path: str, reason: str | None = None) -> None:
    detail = reason or f"only {ALLOWED_CONTAINER} inspect/exec allowed"
    body = json.dumps({"message": f"Forbidden by docker-exec-proxy: {detail}"}).encode("utf-8") + b"\n"
    resp = (
        b"HTTP/1.1 403 Forbidden\r\n"
        b"Content-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\n".encode("ascii")
        + b"Connection: close\r\n\r\n"
        + body
    )
    try:
        client_sock.sendall(resp)
    except OSError:
        pass
    logger.warning("DENY %s %s (%s)", method, path, detail)


def _decode_chunked_body(client_sock: socket.socket, initial_prefix: bytes, max_bytes: int) -> bytes | None:
    """Read and decode an HTTP/1.1 chunked body up to `max_bytes`; return None on error/overflow."""
    buf = bytearray(initial_prefix)
    decoded = bytearray()
    pos = 0
    while True:
        while b"\r\n" not in buf[pos:]:
            chunk = client_sock.recv(4096)
            if not chunk:
                return None
            buf.extend(chunk)
            if len(buf) > max_bytes * 2:
                return None
        crlf = buf.find(b"\r\n", pos)
        size_line = bytes(buf[pos:crlf]).split(b";", 1)[0].strip()
        try:
            chunk_size = int(size_line, 16)
        except ValueError:
            return None
        if chunk_size < 0:
            return None
        pos = crlf + 2
        if chunk_size == 0:
            # Consume trailing CRLF after final 0-size chunk
            while len(buf) - pos < 2:
                more = client_sock.recv(4096)
                if not more:
                    break
                buf.extend(more)
            return bytes(decoded)
        if len(decoded) + chunk_size > max_bytes:
            return None
        need_end = pos + chunk_size + 2
        while len(buf) < need_end:
            more = client_sock.recv(min(65536, need_end - len(buf)))
            if not more:
                return None
            buf.extend(more)
        decoded.extend(buf[pos : pos + chunk_size])
        pos = need_end


def _read_exact_body(
    client_sock: socket.socket,
    body_prefix: bytes,
    hdr_map: dict[str, list[str]],
    max_bytes: int = MAX_BODY_BYTES,
) -> tuple[bytes | None, str | None]:
    """Read exact HTTP request body (rejecting CL+TE smuggling or oversized payloads)."""
    has_cl = "content-length" in hdr_map
    te_vals = [v.lower() for v in hdr_map.get("transfer-encoding", [])]
    has_te = len(te_vals) > 0
    if has_cl and has_te:
        return None, "ambiguous Content-Length and Transfer-Encoding headers"

    if has_te:
        if not any("chunked" in v for v in te_vals):
            return None, "unsupported Transfer-Encoding"
        decoded = _decode_chunked_body(client_sock, body_prefix, max_bytes)
        if decoded is None:
            return None, "malformed or oversized chunked request body"
        return decoded, None

    if has_cl:
        cl_vals = hdr_map["content-length"]
        if len(set(v.strip() for v in cl_vals)) != 1:
            return None, "conflicting Content-Length headers"
        try:
            content_length = int(cl_vals[0].strip())
        except ValueError:
            return None, "invalid Content-Length"
        if content_length < 0 or content_length > max_bytes:
            return None, f"Content-Length out of bounds ({content_length})"
        buf = bytearray(body_prefix[:content_length])
        while len(buf) < content_length:
            more = client_sock.recv(min(65536, content_length - len(buf)))
            if not more:
                return None, "unexpected EOF while reading request body"
            buf.extend(more)
        return bytes(buf), None

    return b"", None


def _rebuild_request_head(
    req_line: bytes,
    raw_headers: list[tuple[bytes, bytes]],
    body_len: int,
    *,
    force_close: bool,
) -> bytes:
    """Rebuild sanitized HTTP request headers with exact Content-Length and controlled Connection."""
    new_lines = [req_line]
    for k_b, v_b in raw_headers:
        k_low = k_b.strip().lower()
        if k_low in (b"content-length", b"transfer-encoding"):
            continue
        if force_close and k_low in (b"connection", b"upgrade"):
            continue
        new_lines.append(k_b + b":" + v_b)
    if body_len > 0 or req_line.upper().startswith(b"POST "):
        new_lines.append(f"Content-Length: {body_len}".encode("ascii"))
    if force_close:
        new_lines.append(b"Connection: close")
    return b"\r\n".join(new_lines) + b"\r\n\r\n"


def _record_first_id(capture_kind: str, raw_response: bytes) -> None:
    sep = raw_response.find(b"\r\n\r\n")
    body = raw_response[sep + 4 :] if sep != -1 else raw_response
    m = _ID_JSON_RE.search(body)
    if m:
        found_id = m.group(1).decode("ascii")
        with _LOCK:
            if capture_kind == "container":
                _ALLOWED_CONTAINER_IDS.add(found_id)
            elif capture_kind == "exec":
                if found_id not in _ALLOWED_EXEC_IDS:
                    _ALLOWED_EXEC_IDS.add(found_id)
                    _ALLOWED_EXEC_ORDER.append(found_id)
                    while len(_ALLOWED_EXEC_ORDER) > MAX_TRACKED_EXEC_IDS:
                        evicted = _ALLOWED_EXEC_ORDER.popleft()
                        _ALLOWED_EXEC_IDS.discard(evicted)
    if capture_kind == "container":
        m_img = _IMAGE_JSON_RE.search(body)
        if m_img:
            with _LOCK:
                _ALLOWED_IMAGE_IDS.add(m_img.group(1).decode("ascii"))


def _relay_stream(src: socket.socket, dst: socket.socket) -> None:
    try:
        while True:
            chunk = src.recv(65536)
            if not chunk:
                break
            dst.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def _handle_client(client_sock: socket.socket, addr: tuple[str, int]) -> None:
    upstream: socket.socket | None = None
    try:
        client_sock.settimeout(30.0)
        initial = bytearray()
        while b"\r\n\r\n" not in initial and len(initial) < 65536:
            chunk = client_sock.recv(4096)
            if not chunk:
                return
            initial.extend(chunk)

        sep = initial.find(b"\r\n\r\n")
        if sep <= 0:
            return
        head_bytes = bytes(initial[:sep])
        body_prefix = bytes(initial[sep + 4 :])

        req_line_b, raw_headers, hdr_map = _parse_headers(head_bytes)
        req_line = req_line_b.decode("iso-8859-1", errors="replace")
        parts = req_line.split(" ")
        if len(parts) < 2:
            return
        method, path = parts[0], parts[1]

        if not is_request_allowed(method, path):
            _send_forbidden(client_sock, method, path)
            return

        method_u = method.upper()
        m_exec = _EXEC_PATH_RE.match(path)
        is_exec_start = method_u == "POST" and m_exec is not None and m_exec.group(2) == "start"
        path_no_qs = path.split("?", 1)[0]
        is_exec_create = method_u == "POST" and path_no_qs.endswith("/exec")

        body_bytes, body_err = _read_exact_body(client_sock, body_prefix, hdr_map)
        if body_err is not None or body_bytes is None:
            _send_forbidden(client_sock, method, path, reason=body_err or "invalid request body")
            return

        if is_exec_create:
            ok_create, reason_create = validate_exec_create_body(body_bytes)
            if not ok_create:
                _send_forbidden(client_sock, method, path, reason=reason_create)
                return

        if is_exec_start:
            ok_start, reason_start = validate_exec_start_request(hdr_map, body_bytes)
            if not ok_start:
                _send_forbidden(client_sock, method, path, reason=reason_start)
                return

        logger.info("ALLOW %s %s from %s", method, path, addr[0])
        capture_kind: str | None = None
        if method_u == "GET" and f"/containers/{ALLOWED_CONTAINER}/json" in path_no_qs:
            capture_kind = "container"
        elif is_exec_create:
            capture_kind = "exec"

        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        upstream.connect(DOCKER_SOCK)

        if is_exec_start:
            # Forward ONLY exact validated request (no trailing smuggled bytes)
            sanitized_head = _rebuild_request_head(
                req_line_b, raw_headers, len(body_bytes), force_close=False
            )
            upstream.settimeout(30.0)
            upstream.sendall(sanitized_head + body_bytes)

            # Inspect upstream HTTP response headers BEFORE permitting bidirectional relay
            resp_buf = bytearray()
            while b"\r\n\r\n" not in resp_buf and len(resp_buf) < 65536:
                rchunk = upstream.recv(4096)
                if not rchunk:
                    break
                resp_buf.extend(rchunk)

            rsep = resp_buf.find(b"\r\n\r\n")
            if rsep <= 0:
                return
            resp_head = bytes(resp_buf[:rsep])
            if not is_http_101_response(resp_head):
                status_preview = resp_head.split(b"\r\n", 1)[0].decode("iso-8859-1", errors="replace")
                logger.warning("DENY non-101 exec/start upstream response (%s); closing immediately", status_preview)
                _send_forbidden(client_sock, method, path, reason="upstream did not switch protocols (HTTP 101 required)")
                return

            client_sock.sendall(bytes(resp_buf))
            client_sock.settimeout(None)
            upstream.settimeout(None)
            t1 = threading.Thread(target=_relay_stream, args=(client_sock, upstream), daemon=True)
            t2 = threading.Thread(target=_relay_stream, args=(upstream, client_sock), daemon=True)
            t1.start()
            t2.start()
            t2.join()
            t1.join(timeout=2.0)
            return

        # Single-request non-upgrade mode: force Connection: close & exact Content-Length framing
        sanitized_head = _rebuild_request_head(
            req_line_b, raw_headers, len(body_bytes), force_close=True
        )
        upstream.sendall(sanitized_head + body_bytes)

        # Relay complete single response from Docker daemon back to client.
        # Record allowed container/image/exec IDs strictly BEFORE forwarding bytes to the
        # client so a fast follow-up request (e.g. POST /exec/<id>/start) can never race
        # ahead of `_record_first_id` before upstream EOF arrives.
        captured = bytearray()
        upstream.settimeout(60.0)
        while True:
            resp_chunk = upstream.recv(65536)
            if not resp_chunk:
                break
            if capture_kind is not None and len(captured) < 131072:
                captured.extend(resp_chunk)
                _record_first_id(capture_kind, bytes(captured))
            client_sock.sendall(resp_chunk)
    except OSError as exc:
        logger.debug("Connection closed (%s): %s", addr[0], exc)
    finally:
        for s in (upstream, client_sock):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        _CONN_SEMAPHORE.release()


def main() -> int:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((LISTEN_HOST, LISTEN_PORT))
    srv.listen(64)
    logger.info(
        "Listening on %s:%d -> %s (strictly allowing container '%s', non-privileged attached exec only)",
        LISTEN_HOST,
        LISTEN_PORT,
        DOCKER_SOCK,
        ALLOWED_CONTAINER,
    )
    while True:
        conn, addr = srv.accept()
        _CONN_SEMAPHORE.acquire()
        threading.Thread(target=_handle_client, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    raise SystemExit(main())
