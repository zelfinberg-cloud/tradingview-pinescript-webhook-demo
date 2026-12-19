#!/usr/bin/env python3
"""TradingView webhook receiver (Python standard library only).

Accepts JSON alert POSTs from smart_session_breakout_v6.pine, verifies a shared
secret, deduplicates signals in SQLite, logs accepted signals to SQLite + CSV,
and formats Telegram / Discord / generic broker payloads in dry-run mode
(no external network calls are ever made).

Run:  TV_WEBHOOK_SECRET=mysecret python3 tv_webhook_receiver.py --port 8080
Test: python3 test_tv_webhook.py
"""
from __future__ import annotations

import argparse
import csv
import hmac
import json
import os
import sqlite3
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

MAX_BODY_BYTES = 64 * 1024
VALID_ACTIONS = {"BUY", "SELL", "EXIT_LONG", "EXIT_SHORT", "CLOSE"}
ENTRY_ACTIONS = {"BUY": "buy", "SELL": "sell"}
CSV_FIELDS = [
    "received_at", "signal_id", "dedupe_key", "ticker", "exchange", "timeframe",
    "action", "price", "sl", "tp", "qty", "bar_time",
]


class ValidationError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _num(value: Any, name: str, required: bool = False) -> float | None:
    if value is None or value == "":
        if required:
            raise ValidationError(f"missing field: {name}")
        return None
    if isinstance(value, bool):
        raise ValidationError(f"field {name} must be a number")
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValidationError(f"field {name} must be a number")


def _fmt(x: float | None) -> str:
    if x is None:
        return "-"
    s = f"{x:.8f}".rstrip("0").rstrip(".")
    return s or "0"



class closing_connection:
    """Context manager: commit/rollback like sqlite3's own, and always close."""

    def __init__(self, path: str):
        self.con = sqlite3.connect(path, timeout=10)
        self.con.row_factory = sqlite3.Row

    def __enter__(self) -> sqlite3.Connection:
        return self.con

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is None:
                self.con.commit()
            else:
                self.con.rollback()
        finally:
            self.con.close()


class SignalStore:
    """SQLite-backed idempotency ledger + CSV audit log."""

    def __init__(self, db_path: str, csv_path: str):
        self.db_path = db_path
        self.csv_path = csv_path
        self._lock = threading.Lock()
        for p in (db_path, csv_path):
            d = os.path.dirname(os.path.abspath(p))
            os.makedirs(d, exist_ok=True)
        with self._connect() as con:
            con.execute(
                """CREATE TABLE IF NOT EXISTS signals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    received_at TEXT NOT NULL,
                    signal_id TEXT,
                    dedupe_key TEXT NOT NULL UNIQUE,
                    ticker TEXT NOT NULL,
                    exchange TEXT,
                    timeframe TEXT,
                    action TEXT NOT NULL,
                    price REAL,
                    sl REAL,
                    tp REAL,
                    qty REAL,
                    bar_time TEXT,
                    raw_json TEXT NOT NULL
                )"""
            )
        if not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
            with open(csv_path, "w", newline="", encoding="utf-8") as f:
                csv.DictWriter(f, fieldnames=CSV_FIELDS).writeheader()

    def _connect(self):
        return closing_connection(self.db_path)

    def insert_if_new(self, row: dict[str, Any]) -> bool:
        """Return True if inserted, False if the dedupe key already exists."""
        with self._lock:
            with self._connect() as con:
                try:
                    con.execute(
                        """INSERT INTO signals (received_at, signal_id, dedupe_key, ticker, exchange,
                           timeframe, action, price, sl, tp, qty, bar_time, raw_json)
                           VALUES (:received_at, :signal_id, :dedupe_key, :ticker, :exchange,
                           :timeframe, :action, :price, :sl, :tp, :qty, :bar_time, :raw_json)""",
                        row,
                    )
                except sqlite3.IntegrityError:
                    return False
            new_file = not os.path.exists(self.csv_path)
            with open(self.csv_path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
                if new_file:
                    w.writeheader()
                w.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in CSV_FIELDS})
            return True

    def count(self) -> int:
        with self._connect() as con:
            return int(con.execute("SELECT COUNT(*) FROM signals").fetchone()[0])

    def all(self) -> list[dict[str, Any]]:
        with self._connect() as con:
            return [dict(r) for r in con.execute("SELECT * FROM signals ORDER BY id")]


def normalize(payload: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValidationError("JSON body must be an object")
    ticker = str(payload.get("ticker") or "").strip().upper()
    if not ticker:
        raise ValidationError("missing field: ticker")
    action = str(payload.get("action") or "").strip().upper()
    if not action:
        raise ValidationError("missing field: action")
    if action not in VALID_ACTIONS:
        raise ValidationError(f"unsupported action: {action}")
    timeframe = str(payload.get("timeframe") or "").strip()
    bar_time = str(payload.get("bar_time") or "").strip()
    signal_id = str(payload.get("signal_id") or "").strip()
    if not signal_id and not bar_time:
        raise ValidationError("need signal_id or bar_time for idempotency")
    is_entry = action in ENTRY_ACTIONS
    price = _num(payload.get("price"), "price", required=True)
    qty = _num(payload.get("qty"), "qty", required=is_entry)
    sl = _num(payload.get("sl"), "sl")
    tp = _num(payload.get("tp"), "tp")
    if qty is not None and qty <= 0:
        raise ValidationError("qty must be > 0")
    dedupe_key = f"sid:{signal_id}" if signal_id else f"k:{ticker}|{timeframe}|{bar_time}|{action}"
    return {
        "received_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "signal_id": signal_id or None,
        "dedupe_key": dedupe_key,
        "ticker": ticker,
        "exchange": str(payload.get("exchange") or "").strip().upper() or None,
        "timeframe": timeframe or None,
        "action": action,
        "price": price,
        "sl": sl,
        "tp": tp,
        "qty": qty,
        "bar_time": bar_time or None,
        "raw_json": json.dumps(payload, sort_keys=True, separators=(",", ":")),
    }


def format_outputs(sig: dict[str, Any]) -> dict[str, Any]:
    action = sig["action"]
    icon = {"BUY": "\U0001F7E2", "SELL": "\U0001F534"}.get(action, "\u26AA")
    side = ENTRY_ACTIONS.get(action, "close")
    lines = [
        f"{icon} *{action}* {sig['ticker']} ({sig.get('timeframe') or '-'})",
        f"Price: {_fmt(sig['price'])}",
        f"SL: {_fmt(sig['sl'])} | TP: {_fmt(sig['tp'])}",
        f"Qty: {_fmt(sig['qty'])}",
        f"Bar: {sig.get('bar_time') or '-'}",
        f"ID: {sig.get('signal_id') or sig['dedupe_key']}",
    ]
    telegram = "\n".join(lines)
    discord = "\n".join(l.replace("*", "**") for l in lines)
    if action in ENTRY_ACTIONS:
        broker = {
            "symbol": sig["ticker"],
            "exchange": sig.get("exchange"),
            "side": side,
            "type": "market",
            "qty": sig["qty"],
            "reference_price": sig["price"],
            "stop_loss": sig["sl"],
            "take_profit": sig["tp"],
            "client_order_id": sig.get("signal_id") or sig["dedupe_key"],
            "time_in_force": "gtc",
        }
    else:
        broker = {
            "symbol": sig["ticker"],
            "exchange": sig.get("exchange"),
            "action": "close_position",
            "position_side": "long" if action == "EXIT_LONG" else "short" if action == "EXIT_SHORT" else "any",
            "qty": sig["qty"],
            "reference_price": sig["price"],
            "client_order_id": sig.get("signal_id") or sig["dedupe_key"],
        }
    return {
        "dry_run": True,
        "telegram_markdown": telegram,
        "discord_markdown": discord,
        "broker_order": broker,
    }


class WebhookApp:
    def __init__(self, secret: str, store: SignalStore, log_outputs: bool = True):
        if not secret:
            raise ValueError("a non-empty shared secret is required")
        self.secret = secret
        self.store = store
        self.log_outputs = log_outputs

    def _secret_ok(self, payload: dict[str, Any], headers: dict[str, str] | None) -> bool:
        supplied = payload.get("secret") if isinstance(payload, dict) else None
        if supplied is None and headers:
            supplied = headers.get("x-webhook-secret")
        if not isinstance(supplied, str):
            return False
        return hmac.compare_digest(supplied.encode("utf-8"), self.secret.encode("utf-8"))

    def handle(self, body: bytes, headers: dict[str, str] | None = None) -> tuple[int, dict[str, Any]]:
        headers = {k.lower(): v for k, v in (headers or {}).items()}
        if len(body) > MAX_BODY_BYTES:
            return 413, {"ok": False, "error": "payload too large"}
        text = body.decode("utf-8", errors="replace").strip()
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            # TradingView sends the alert message as-is; if it is not valid JSON, reject.
            return 400, {"ok": False, "error": "malformed JSON"}
        if not isinstance(payload, dict):
            return 400, {"ok": False, "error": "JSON body must be an object"}
        if not self._secret_ok(payload, headers):
            return 401, {"ok": False, "error": "unauthorized"}
        try:
            sig = normalize(payload)
        except ValidationError as e:
            return e.status, {"ok": False, "error": str(e)}
        if not self.store.insert_if_new(sig):
            return 200, {"ok": True, "status": "duplicate_skipped", "dedupe_key": sig["dedupe_key"]}
        outputs = format_outputs(sig)
        if self.log_outputs:
            print(json.dumps({"accepted": sig["dedupe_key"], **outputs}, ensure_ascii=False), flush=True)
        return 200, {"ok": True, "status": "accepted", "dedupe_key": sig["dedupe_key"], "outputs": outputs}


def make_handler(app: WebhookApp):
    class Handler(BaseHTTPRequestHandler):
        server_version = "TVWebhookReceiver/1.0"

        def _send(self, status: int, obj: dict[str, Any]) -> None:
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.rstrip("/") in ("", "/health"):
                self._send(200, {"ok": True, "status": "healthy", "signals": app.store.count()})
            else:
                self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path.split("?")[0].rstrip("/") not in ("", "/webhook", "/tv"):
                self._send(404, {"ok": False, "error": "not found"})
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._send(400, {"ok": False, "error": "bad Content-Length"})
                return
            if length > MAX_BODY_BYTES:
                self._send(413, {"ok": False, "error": "payload too large"})
                return
            body = self.rfile.read(length) if length > 0 else b""
            status, obj = app.handle(body, dict(self.headers.items()))
            self._send(status, obj)

        def log_message(self, fmt: str, *args: Any) -> None:
            sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser(description="TradingView webhook receiver (dry-run)")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--db", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "signals.sqlite"))
    ap.add_argument("--csv", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "signals.csv"))
    args = ap.parse_args()
    secret = os.environ.get("TV_WEBHOOK_SECRET", "")
    if not secret:
        sys.exit("Set TV_WEBHOOK_SECRET to the same secret used in the Pine script's alert inputs.")
    app = WebhookApp(secret, SignalStore(args.db, args.csv))
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(app))
    print(f"Listening on http://{args.host}:{args.port}/webhook (dry-run, no external calls)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.server_close()


if __name__ == "__main__":
    main()
