#!/usr/bin/env python3
"""Automated tests for tv_webhook_receiver.py (stdlib unittest only)."""
import csv
import json
import os
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

from tv_webhook_receiver import SignalStore, WebhookApp, make_handler

SECRET = "test-secret-123"


def alert(**over):
    base = {
        "secret": SECRET,
        "signal_id": "NSE:RELIANCE-5-1797600000000-BUY",
        "ticker": "RELIANCE",
        "exchange": "NSE",
        "timeframe": "5",
        "action": "BUY",
        "price": 2510.5,
        "sl": 2495.25,
        "tp": 2541.0,
        "qty": 6,
        "bar_time": "2026-12-18T04:15:00+0000",
    }
    base.update(over)
    return base


class ReceiverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = os.path.join(cls.tmp.name, "signals.sqlite")
        cls.csv = os.path.join(cls.tmp.name, "signals.csv")
        cls.store = SignalStore(cls.db, cls.csv)
        cls.app = WebhookApp(SECRET, cls.store, log_outputs=False)
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cls.app))
        cls.port = cls.srv.server_address[1]
        cls.thread = threading.Thread(target=cls.srv.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.tmp.cleanup()

    def post(self, body, path="/webhook", headers=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body)
        if isinstance(body, str):
            body = body.encode("utf-8")
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=body, method="POST",
            headers={"Content-Type": "application/json", **(headers or {})},
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode())

    def csv_rows(self):
        with open(self.csv, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def test_01_health(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/health", timeout=5) as r:
            self.assertEqual(r.status, 200)

    def test_02_valid_buy_accepted_and_logged(self):
        status, res = self.post(alert())
        self.assertEqual(status, 200)
        self.assertEqual(res["status"], "accepted")
        out = res["outputs"]
        self.assertTrue(out["dry_run"])
        self.assertIn("*BUY* RELIANCE (5)", out["telegram_markdown"])
        self.assertIn("SL: 2495.25 | TP: 2541", out["telegram_markdown"])
        self.assertIn("**BUY** RELIANCE", out["discord_markdown"])
        bo = out["broker_order"]
        self.assertEqual(bo["side"], "buy")
        self.assertEqual(bo["symbol"], "RELIANCE")
        self.assertEqual(bo["qty"], 6.0)
        self.assertEqual(bo["stop_loss"], 2495.25)
        self.assertEqual(bo["take_profit"], 2541.0)
        self.assertEqual(bo["client_order_id"], "NSE:RELIANCE-5-1797600000000-BUY")
        rows = self.csv_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["action"], "BUY")
        self.assertEqual(rows[0]["ticker"], "RELIANCE")
        self.assertNotIn("secret", rows[0])  # secret never written to CSV
        self.assertEqual(self.store.count(), 1)

    def test_03_valid_sell_accepted(self):
        status, res = self.post(alert(signal_id="NSE:RELIANCE-5-1797600300000-SELL", action="SELL",
                                      price=2480.0, sl=2496.0, tp=2448.0, qty=5,
                                      bar_time="2026-12-18T04:20:00+0000"))
        self.assertEqual(status, 200)
        self.assertEqual(res["status"], "accepted")
        self.assertEqual(res["outputs"]["broker_order"]["side"], "sell")
        self.assertIn("*SELL* RELIANCE", res["outputs"]["telegram_markdown"])
        self.assertEqual(len(self.csv_rows()), 2)

    def test_04_wrong_secret_401(self):
        status, res = self.post(alert(secret="wrong", signal_id="X-1"))
        self.assertEqual(status, 401)
        self.assertFalse(res["ok"])

    def test_05_missing_secret_401(self):
        a = alert(signal_id="X-2")
        del a["secret"]
        status, _ = self.post(a)
        self.assertEqual(status, 401)

    def test_06_header_secret_accepted(self):
        a = alert(signal_id="HDR-1", action="EXIT_LONG")
        del a["secret"]
        status, res = self.post(a, headers={"X-Webhook-Secret": SECRET})
        self.assertEqual(status, 200)
        self.assertEqual(res["outputs"]["broker_order"]["action"], "close_position")

    def test_07_malformed_json_400(self):
        status, res = self.post('{"secret": "%s", "ticker": "RELIANCE", ' % SECRET)
        self.assertEqual(status, 400)
        self.assertEqual(res["error"], "malformed JSON")

    def test_08_malformed_json_without_secret_400(self):
        status, res = self.post("not json at all")
        self.assertEqual(status, 400)
        self.assertEqual(res["error"], "malformed JSON")

    def test_09_duplicate_signal_id_skipped_one_csv_row(self):
        a = alert(signal_id="DUP-1", ticker="TCS")
        s1, r1 = self.post(a)
        before = len([r for r in self.csv_rows() if r["signal_id"] == "DUP-1"])
        s2, r2 = self.post(a)
        s3, r3 = self.post(dict(a, price=9999))  # replay with altered price still same id
        after = len([r for r in self.csv_rows() if r["signal_id"] == "DUP-1"])
        self.assertEqual((s1, s2, s3), (200, 200, 200))
        self.assertEqual(r1["status"], "accepted")
        self.assertEqual(r2["status"], "duplicate_skipped")
        self.assertEqual(r3["status"], "duplicate_skipped")
        self.assertEqual(before, 1)
        self.assertEqual(after, 1)

    def test_10_duplicate_by_composite_key_without_signal_id(self):
        a = alert(ticker="INFY", bar_time="2026-12-18T05:00:00+0000")
        del a["signal_id"]
        s1, r1 = self.post(a)
        s2, r2 = self.post(a)
        self.assertEqual(r1["status"], "accepted")
        self.assertEqual(r2["status"], "duplicate_skipped")
        rows = [r for r in self.csv_rows() if r["ticker"] == "INFY"]
        self.assertEqual(len(rows), 1)

    def test_11_missing_required_field_400(self):
        a = alert(signal_id="NOQTY")
        del a["qty"]
        status, res = self.post(a)
        self.assertEqual(status, 400)
        self.assertIn("qty", res["error"])

    def test_12_unsupported_action_400(self):
        status, res = self.post(alert(signal_id="BADACT", action="HOLD"))
        self.assertEqual(status, 400)

    def test_13_sqlite_persists_across_reopen(self):
        reopened = SignalStore(self.db, self.csv)
        self.assertEqual(reopened.count(), self.store.count())
        self.assertEqual(reopened.count(), len(self.csv_rows()))


if __name__ == "__main__":
    unittest.main(verbosity=2)
