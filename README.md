# TradingView demo package — Smart Session Breakout v6 + webhook receiver

Demo build for pitching custom Pine Script / TradingView webhook work. Educational sample, not financial advice. Nothing here places real orders or calls Telegram, Discord, or any broker.

## Files

| File | What it is |
|---|---|
| `smart_session_breakout_v6.pine` | Pine Script v6 strategy: opening-range/session breakout, non-repainting HTF EMA trend filter, ATR stop / target / trailing stop, risk-% position sizing, on-chart dashboard, JSON `alert()` webhook payloads. |
| `tv_webhook_receiver.py` | Standard-library HTTP receiver for those alerts: secret check, SQLite idempotency, SQLite + `signals.csv` logging, dry-run Telegram / Discord / broker payloads. |
| `test_tv_webhook.py` | 13 automated tests against a live local instance of the receiver. |

## What it proves

- **Strategy logic:** builds the opening range (default 09:30–10:00 America/New_York), then takes a close above range high (long) or below range low (short) inside the entry window, at most one long and one short per session, optional flatten before the close.
- **No repainting from the higher timeframe:** the trend filter uses `request.security(..., [close[1], ta.ema(close, emaLen)[1]], lookahead = barmerge.lookahead_off)`, i.e. the last *closed* HTF bar.
- **Risk management:** stop = entry ± ATR × 1.5, target = entry ± ATR × 3.0 (inputs), ATR trailing stop that only ratchets in the trade's favour, quantity = equity × risk% ÷ (stop distance × point value).
- **Dashboard:** status, HTF trend, ATR, risk %, open P&L, win rate.
- **Webhook contract:** each entry/exit fires a JSON alert:
  `{"secret","signal_id","ticker","exchange","timeframe","action","price","sl","tp","qty","bar_time"}`
  `action` is `BUY`, `SELL`, `EXIT_LONG` or `EXIT_SHORT`. `signal_id` = ticker-timeframe-barTime-side.
- **Receiver safety:** missing/wrong secret → 401; malformed JSON → 400; bad fields → 400; a repeated `signal_id` (or ticker+timeframe+bar_time+action when no id) → 200 `duplicate_skipped` with no second log row, so a TradingView retry can't double-fire.

## Use the Pine script in TradingView

1. Open TradingView → **Pine Editor** → paste the contents of `smart_session_breakout_v6.pine` → **Add to chart**.
2. In the strategy settings, set the session timezone/windows and, under **Webhook alerts**, replace `CHANGE_ME` with your own secret.
3. Create an alert on the strategy, condition **Any alert() function call**, and set the webhook URL to your receiver (e.g. `https://your-host/webhook`). Leave the message as default; `alert()` supplies the JSON.

Note: the script passes a parser check and a manual syntax review, but it has not been compiled inside TradingView itself (no TradingView access from this machine). Compile it in the Pine Editor before showing a client.

## Run the webhook receiver

```bash
python3 test_tv_webhook.py                      # expect: Ran 13 tests ... OK

export TV_WEBHOOK_SECRET='your-secret'          # must match the Pine input
python3 tv_webhook_receiver.py --port 8080      # POST http://localhost:8080/webhook
```

Sample request:

```bash
curl -s -X POST http://localhost:8080/webhook -H 'Content-Type: application/json' -d '{
  "secret":"your-secret","signal_id":"RELIANCE-5-1797600000000-BUY","ticker":"RELIANCE",
  "exchange":"NSE","timeframe":"5","action":"BUY","price":2510.5,"sl":2495.25,"tp":2541.0,
  "qty":6,"bar_time":"2026-12-18T04:15:00+0000"}'
```

Accepted signals are stored in `data/signals.sqlite` and appended to `data/signals.csv`. The secret can also be sent as an `X-Webhook-Secret` header. TradingView can only reach a public HTTPS URL, so for a live demo put the receiver behind a tunnel or a small host.
