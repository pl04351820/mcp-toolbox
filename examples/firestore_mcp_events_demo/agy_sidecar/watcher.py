#!/usr/bin/env python3
"""Jetski (AGY) Sidecar that bridges SEP-3415 Firestore MCP Events into Jetski.

Connects to MCP Toolbox `events/stream` (Streamable HTTP SSE backed by Firestore
Watch), persists the latest cursor to disk for lossless reconnect replay, and
wakes a Jetski conversation via `agentapi` (or `jetski` CLI) on every occurrence.

Zero third-party dependencies (Python 3 stdlib only).
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
import uuid

PROTOCOL_VERSION = "2026-07-28"
EVENTS_EXT_URI = "io.modelcontextprotocol/events"
JETSKI_CLI = os.environ.get("JETSKI_CLI") or shutil.which("jetski") or ""
UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)

USE_COLOR = False


def style(text: str, code: str) -> str:
    if not USE_COLOR:
        return text
    return f"\033[{code}m{text}\033[0m"


def log(msg: str, color: str = "") -> None:
    ts = time.strftime("%H:%M:%S")
    prefix = style(f"[{ts}]", "2")
    body = style(msg, color) if color else msg
    print(f"{prefix} {body}", flush=True)


def load_cursor(path: pathlib.Path) -> str:
    try:
        return path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""


def save_cursor(path: pathlib.Path, cursor: str) -> None:
    if not cursor:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(cursor + "\n", encoding="utf-8")
    tmp.replace(path)


def clean_agentapi_env() -> dict[str, str]:
    env = dict(os.environ)
    # Unset tool-call source metadata so sidecar / shell triggers never hit
    # cross-project messaging errors.
    env.pop("ANTIGRAVITY_SOURCE_METADATA", None)
    return env


def extract_uuid(text: str) -> str:
    m = UUID_RE.search(text or "")
    return m.group(0) if m else ""


def extract_latest_assistant_reply(trajectory_text: str) -> tuple[str, bool]:
    """Parse `jetski get-conversation` output for the latest assistant reply."""
    blocks = re.split(r"^={20,}\s*$", trajectory_text, flags=re.MULTILINE)
    latest_text = ""
    latest_done = False
    for block in blocks:
        lines = block.strip().splitlines()
        if not lines:
            continue
        header = lines[0]
        if "Role: assistant" in header:
            latest_done = "Status: done" in header
            latest_text = "\n".join(lines[1:]).strip()
    return latest_text, latest_done


def wait_for_jetski_reply(
    conv_id: str,
    env: dict[str, str],
    t0: float,
    timeout_s: float = 30.0,
) -> str:
    """Wait for the woken Jetski agent turn to complete and print its reply."""
    if not conv_id or not os.path.exists(JETSKI_CLI):
        return ""
    cmd = [JETSKI_CLI, "get-conversation", "--conversation", conv_id]
    if env.get("ANTIGRAVITY_LS_ADDRESS"):
        cmd += ["--address", env["ANTIGRAVITY_LS_ADDRESS"]]
    if env.get("ANTIGRAVITY_CSRF_TOKEN"):
        cmd += ["--csrf_token", env["ANTIGRAVITY_CSRF_TOKEN"]]

    deadline = time.perf_counter() + timeout_s
    last_text = ""
    while time.perf_counter() < deadline:
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
        if proc.returncode == 0:
            reply_text, is_done = extract_latest_assistant_reply(proc.stdout)
            if reply_text:
                last_text = reply_text
            if is_done and reply_text:
                total_ms = (time.perf_counter() - t0) * 1000.0
                log(
                    f"Jetski Agent Reply (conv={conv_id[:8]}, end-to-end={total_ms:.0f} ms):",
                    "1;32",
                )
                for line in reply_text.splitlines():
                    print(f"  {style('│', '32')} {line}", flush=True)
                return reply_text
        time.sleep(0.35)
    if last_text:
        log(f"Jetski Agent Reply (partial after {timeout_s:.0f}s):", "33")
        for line in last_text.splitlines():
            print(f"  {style('│', '33')} {line}", flush=True)
    else:
        log(f"(timed out after {timeout_s:.0f}s waiting for Jetski reply)", "33")
    return last_text


def wake_jetski(
    occ: dict,
    target_conv_id: str,
    model: str,
    prompt_prefix: str,
    dry_run: bool,
    stream_reply: bool,
    reply_log: str,
) -> str:
    event_id = occ.get("eventId", "")
    event_name = occ.get("name", "")
    cursor = occ.get("cursor", "")
    data_str = json.dumps(occ.get("data", {}), ensure_ascii=False)
    prompt = (
        f"{prompt_prefix}\n\n"
        f"Event: {event_name} (eventId={event_id}, cursor={cursor})\n"
        f"Payload: {data_str}"
    )

    if dry_run:
        log(f"[DRY-RUN] Would wake Jetski with: {prompt}", "33")
        return ""

    env = clean_agentapi_env()
    t0 = time.perf_counter()
    agentapi_bin = shutil.which("agentapi") or ""
    conv_id = ""

    if target_conv_id:
        if agentapi_bin:
            cmd = [agentapi_bin, "send-message", target_conv_id, prompt]
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"agentapi send-message failed: {proc.stderr.strip()}")
        elif JETSKI_CLI and os.path.exists(JETSKI_CLI):
            cmd = [JETSKI_CLI, "send-message", "--conversation", target_conv_id, "--prompt", prompt]
            if env.get("ANTIGRAVITY_LS_ADDRESS"):
                cmd += ["--address", env["ANTIGRAVITY_LS_ADDRESS"]]
            if env.get("ANTIGRAVITY_CSRF_TOKEN"):
                cmd += ["--csrf_token", env["ANTIGRAVITY_CSRF_TOKEN"]]
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"jetski send-message failed: {proc.stderr.strip()}")
        else:
            raise RuntimeError("neither agentapi nor jetski CLI found in PATH")
        conv_id = target_conv_id
        elapsed = (time.perf_counter() - t0) * 1000.0
        log(f"Woke existing Jetski conversation {target_conv_id} ({elapsed:.0f} ms)", "1;36")
    else:
        # Start a fresh Jetski conversation using agentapi (inherits active workspace)
        # or jetski CLI if agentapi is unavailable.
        title = f"Firestore Event: {event_name} ({event_id or 'live'})"
        if agentapi_bin:
            cmd = [agentapi_bin, "new-conversation", f"--model={model}", f"--title={title}", prompt]
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"agentapi new-conversation failed: {proc.stderr.strip()}")
            conv_id = extract_uuid(proc.stdout + "\n" + proc.stderr)
        elif JETSKI_CLI and os.path.exists(JETSKI_CLI):
            cmd = [JETSKI_CLI, "new-conversation", "--prompt", prompt]
            if env.get("ANTIGRAVITY_LS_ADDRESS"):
                cmd += ["--address", env["ANTIGRAVITY_LS_ADDRESS"]]
            if env.get("ANTIGRAVITY_CSRF_TOKEN"):
                cmd += ["--csrf_token", env["ANTIGRAVITY_CSRF_TOKEN"]]
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"jetski new-conversation failed: {proc.stderr.strip()}")
            conv_id = extract_uuid(proc.stdout + "\n" + proc.stderr)
        else:
            raise RuntimeError("neither agentapi nor jetski CLI found in PATH")

        elapsed = (time.perf_counter() - t0) * 1000.0
        log(f"Woke Jetski agent -> conversation {conv_id or '<new>'} ({elapsed:.0f} ms)", "1;35")

    reply_text = ""
    if stream_reply and conv_id:
        reply_text = wait_for_jetski_reply(conv_id, env, t0)

    if conv_id and reply_log:
        pathlib.Path(reply_log).parent.mkdir(parents=True, exist_ok=True)
        with open(reply_log, "a", encoding="utf-8") as rf:
            rf.write(
                json.dumps(
                    {
                        "eventId": event_id,
                        "eventName": event_name,
                        "cursor": cursor,
                        "conversationId": conv_id,
                        "reply": reply_text,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )

    return conv_id


def stream_loop(args: argparse.Namespace) -> int:
    global USE_COLOR
    USE_COLOR = args.color or sys.stdout.isatty()
    parsed = urllib.parse.urlparse(args.toolbox_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    cursor_path = pathlib.Path(args.cursor_file)
    handled = 0

    log("AGY Firestore Events Sidecar starting", "1;36")
    log(
        f"  toolbox = {args.toolbox_url} | event = {args.event_name} | stream_id = {args.stream_id or '(collection)'}",
        "2",
    )
    log(f"  cursor_file = {cursor_path}", "2")

    while True:
        cursor = load_cursor(cursor_path)
        log(f"Connecting to events/stream (cursor={cursor or '<live-tail>'}) ...", "36")
        conn = (
            http.client.HTTPSConnection(host, port, timeout=None)
            if parsed.scheme == "https"
            else http.client.HTTPConnection(host, port, timeout=None)
        )
        req_params: dict = {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
                "io.modelcontextprotocol/clientInfo": {"name": "jetski-firestore-sidecar", "version": "0.1.0"},
                "io.modelcontextprotocol/clientCapabilities": {
                    "extensions": {EVENTS_EXT_URI: {}},
                },
            },
            "name": args.event_name,
        }
        if args.stream_id:
            req_params["arguments"] = {"stream_id": args.stream_id}
        if cursor:
            req_params["cursor"] = cursor

        body = json.dumps({
            "jsonrpc": "2.0",
            "id": f"sidecar-{uuid.uuid4().hex[:8]}",
            "method": "events/stream",
            "params": req_params,
        }).encode("utf-8")

        try:
            conn.request(
                "POST",
                "/mcp",
                body=body,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "MCP-Protocol-Version": PROTOCOL_VERSION,
                    "Mcp-Method": "events/stream",
                    "Mcp-Name": args.event_name,
                },
            )
            resp = conn.getresponse()
            if resp.status != 200:
                err_body = resp.read().decode("utf-8", errors="replace")
                log(f"ERROR: HTTP {resp.status}: {err_body}", "1;31")
                conn.close()
                time.sleep(2)
                continue

            current_sse_event = ""
            while True:
                raw_line = resp.readline()
                if not raw_line:
                    log("SSE stream closed by server; reconnecting in 1s...", "33")
                    break
                line = raw_line.decode("utf-8", errors="replace").strip()
                if not line:
                    current_sse_event = ""
                    continue
                if line.startswith(": events-stream-open"):
                    log("Firestore Watch active (0 polling). Waiting for push events...", "1;36")
                elif line.startswith("event: "):
                    current_sse_event = line[len("event: "):].strip()
                elif line.startswith("data: "):
                    msg = json.loads(line[len("data: "):])
                    if current_sse_event == "error" or "error" in msg:
                        log(f"SSE stream error frame from server: {msg.get('error', msg)}; reconnecting...", "1;31")
                        break
                    if msg.get("method") != "notifications/events/occurrence":
                        continue
                    occ = msg["params"]
                    log(
                        f"PUSH RECEIVED! eventId={occ.get('eventId')} "
                        f"cursor={occ.get('cursor')}",
                        "1;33",
                    )
                    log(f"  data={json.dumps(occ.get('data', {}), ensure_ascii=False)}", "2")
                    try:
                        wake_jetski(
                            occ=occ,
                            target_conv_id=args.target_conv_id,
                            model=args.model,
                            prompt_prefix=args.prompt_prefix,
                            dry_run=args.dry_run,
                            stream_reply=args.stream_reply,
                            reply_log=args.reply_log,
                        )
                        save_cursor(cursor_path, occ.get("cursor", ""))
                        log(f"Persisted cursor -> {occ.get('cursor', '')}", "2")
                        handled += 1
                        if args.max_events > 0 and handled >= args.max_events:
                            log(f"Handled {handled} event(s); exiting cleanly.", "36")
                            conn.close()
                            return 0
                    except Exception as exc:
                        log(
                            f"ERROR waking Jetski for eventId={occ.get('eventId')}: {exc}; "
                            f"reconnecting from last persisted cursor to avoid skipping it",
                            "1;31",
                        )
                        break
        except KeyboardInterrupt:
            log("Interrupted; shutting down cleanly.", "33")
            return 0
        except Exception as exc:
            log(f"Connection error: {exc}; retrying in 2s...", "33")
        finally:
            try:
                conn.close()
            except Exception:
                pass
        time.sleep(2)


def main() -> int:
    data_dir = os.environ.get("ANTIGRAVITY_EXECUTABLE_DATA_DIR", "/tmp/agy_firestore_sidecar")
    parser = argparse.ArgumentParser(description="AGY/Jetski sidecar for SEP-3415 Firestore MCP Events")
    parser.add_argument("--toolbox-url", default=os.environ.get("TOOLBOX_URL", "http://127.0.0.1:5055"))
    parser.add_argument("--event-name", default=os.environ.get("EVENT_NAME", "agent_task_events"))
    parser.add_argument("--stream-id", default=os.environ.get("STREAM_ID", "task-42"))
    parser.add_argument("--target-conv-id", default=os.environ.get("TARGET_CONV_ID", ""))
    parser.add_argument("--model", default=os.environ.get("JETSKI_MODEL", "flash"))
    parser.add_argument(
        "--prompt-prefix",
        default=os.environ.get(
            "PROMPT_PREFIX",
            "A Firestore MCP Event (SEP-3415) just arrived via Firestore Watch. Reply in English in 2 concise bullet points: (1) acknowledge eventId, stream/collection and payload, (2) state the immediate next action:",
        ),
    )
    parser.add_argument("--cursor-file", default=os.path.join(data_dir, "cursor.txt"))
    parser.add_argument("--reply-log", default=os.environ.get("REPLY_LOG", ""))
    parser.add_argument("--max-events", type=int, default=int(os.environ.get("MAX_EVENTS", "0")))
    parser.add_argument("--stream-reply", action="store_true", help="Print live Jetski reply to stdout")
    parser.add_argument("--color", action="store_true", help="Force ANSI colors")
    parser.add_argument("--dry-run", action="store_true", help="Print wakeup prompt without calling agentapi")
    return stream_loop(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
