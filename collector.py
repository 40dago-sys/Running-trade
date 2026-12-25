import asyncio
import datetime
import inspect
import json
import os
import signal
import time
from zoneinfo import ZoneInfo

import gspread
from google.oauth2.service_account import Credentials
import websockets

WIB = ZoneInfo("Asia/Jakarta")
WS_URL = "wss://stock.arjum.com/ws/running-trade"
SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


def load_config(path: str = "config.json") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def get_session_window_wib(
    now_wib: datetime.datetime, cfg: dict
) -> tuple[str, datetime.time, datetime.time] | None:
    date_str = now_wib.strftime("%Y-%m-%d")
    holidays = set(cfg.get("idx_holidays_yyyy_mm_dd", []))
    weekday = now_wib.weekday()  # 0=Mon .. 4=Fri, 5=Sat, 6=Sun

    if weekday >= 5 or date_str in holidays:
        return None

    mh = cfg["market_hours_wib"]
    is_session_1 = now_wib.time() < datetime.time(12, 30)
    session_label = "S1" if is_session_1 else "S2"
    prefix = "s1" if is_session_1 else "s2"
    day_key = "fri" if weekday == 4 else "mon_thu"

    start_t = datetime.time.fromisoformat(mh[f"{prefix}_{day_key}_start"])
    end_t = datetime.time.fromisoformat(mh[f"{prefix}_{day_key}_end"])

    return session_label, start_t, end_t


def get_sheets_worksheet(cfg: dict, trade_date_str: str):
    raw_sa = os.environ.get("GCP_SERVICE_ACCOUNT_JSON", "").strip()
    if not raw_sa:
        raise RuntimeError("Missing GCP_SERVICE_ACCOUNT_JSON secret/env")

    sa_info = json.loads(raw_sa)
    creds = Credentials.from_service_account_info(sa_info, scopes=SCOPES)
    client = gspread.authorize(creds)

    spreadsheet_id = cfg["output"]["spreadsheet_id"]
    sh = client.open_by_key(spreadsheet_id)

    prefix = cfg["output"].get("sheet_tab_prefix", "RT_S1")
    tab_name = f"{prefix}_{trade_date_str}"

    try:
        ws = sh.worksheet(tab_name)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=tab_name, rows=2000, cols=10)
        ws.append_row(
            ["Date", "Time_WIB", "Ticker", "Action", "Price", "Lot", "Value", "Pct_Change", "Trade_No"],
            value_input_option="USER_ENTERED",
        )

    return ws


def sanitize_ticker(raw_ticker) -> str:
    ticker = str(raw_ticker or "").strip().upper()
    if ticker in ("TRUE", "FALSE"):
        return f"'{ticker}"
    return ticker


def flush_batch(ws, buffer: list[list], seen_keys: set[str]):
    if not buffer:
        return

    unique_rows = []
    for row in buffer:
        dedup_key = f"{row[0]}|{row[8]}"  # Date|Trade_No
        if dedup_key not in seen_keys:
            seen_keys.add(dedup_key)
            unique_rows.append(row)

    buffer.clear()
    if not unique_rows:
        return

    ws.append_rows(unique_rows, value_input_option="USER_ENTERED")
    print(f"[FLUSH] Appended {len(unique_rows)} clean rows to Google Sheets.", flush=True)


def connect_ws(api_key: str):
    headers = {"X-API-Key": api_key}
    params = inspect.signature(websockets.connect).parameters
    kwargs = {
        "ping_interval": 20,
        "ping_timeout": 20,
    }
    if "additional_headers" in params:
        kwargs["additional_headers"] = headers
    elif "extra_headers" in params:
        kwargs["extra_headers"] = headers
    return websockets.connect(WS_URL, **kwargs)


async def run_collector():
    cfg = load_config("config.json")
    api_key = os.environ.get("ARJUM_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("Missing ARJUM_API_KEY secret/env")

    now_init = datetime.datetime.now(WIB)
    window = get_session_window_wib(now_init, cfg)
    if window is None:
        print(f"[SKIP] Non-trading day or IDX holiday: {now_init.strftime('%Y-%m-%d')}", flush=True)
        return

    session_label, start_time, end_time = window
    buffer_min = int(cfg["market_hours_wib"].get("shutdown_buffer_minutes", 3))
    hard_stop_dt = datetime.datetime.combine(now_init.date(), end_time, tzinfo=WIB) + datetime.timedelta(
        minutes=buffer_min
    )
    print(
        f"[INIT] Session {session_label} | Window: {start_time.strftime('%H:%M:%S')}-{end_time.strftime('%H:%M:%S')} WIB "
        f"| Hard stop: {hard_stop_dt.strftime('%H:%M:%S')} WIB",
        flush=True,
    )

    ws = get_sheets_worksheet(cfg, now_init.strftime("%Y-%m-%d"))
    row_buffer: list[list] = []
    seen_keys: set[str] = set()
    last_flush = time.monotonic()

    flush_seconds = float(cfg["output"].get("batch_flush_seconds", 20))
    max_batch_rows = int(cfg["output"].get("max_batch_rows", 250))
    backoff_list = cfg.get("reconnect", {}).get("backoff_schedule_seconds", [2, 5, 10, 30])

    stop_requested = False

    def _handle_stop(*_):
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    filter_msg = {
        "type": "filter",
        "action": cfg["filter"].get("action"),
        "codes": cfg["filter"].get("codes"),
        "min_lot": cfg["filter"].get("min_lot"),
        "min_value": cfg["filter"].get("min_value"),
    }

    attempt = 0
    while not stop_requested and datetime.datetime.now(WIB) < hard_stop_dt:
        try:
            async with connect_ws(api_key) as ws_conn:
                attempt = 0
                print("[WS] Connected to running-trade stream.", flush=True)
                await ws_conn.send(json.dumps(filter_msg))

                while not stop_requested and datetime.datetime.now(WIB) < hard_stop_dt:
                    if row_buffer and (
                        len(row_buffer) >= max_batch_rows or (time.monotonic() - last_flush) >= flush_seconds
                    ):
                        flush_batch(ws, row_buffer, seen_keys)
                        last_flush = time.monotonic()

                    try:
                        raw = await asyncio.wait_for(ws_conn.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue

                    msg = json.loads(raw)
                    msg_type = msg.get("type")

                    if msg_type == "filter_applied":
                        print(f"[FILTER_APPLIED] matched={msg.get('matched')}", flush=True)
                    elif msg_type == "filter_error":
                        print(f"[FILTER_ERROR] {msg.get('message')}", flush=True)
                    elif msg_type == "trade":
                        d = msg.get("data") or {}
                        trade_time_str = str(d.get("a") or "")
                        try:
                            t_obj = datetime.time.fromisoformat(trade_time_str)
                        except ValueError:
                            continue

                        if not (start_time <= t_obj <= end_time):
                            continue

                        val = d.get("v")
                        min_val = cfg["filter"].get("min_value")
                        if min_val is not None and (val is None or float(val) < float(min_val)):
                            continue

                        trade_date = datetime.datetime.now(WIB).strftime("%Y-%m-%d")
                        row = [
                            trade_date,
                            trade_time_str,
                            sanitize_ticker(d.get("t")),
                            str(d.get("c") or ""),
                            int(d["p"]) if d.get("p") is not None else 0,
                            int(d["l"]) if d.get("l") is not None else 0,
                            int(d["v"]) if d.get("v") is not None else 0,
                            float(d["pc"]) if d.get("pc") is not None else 0.0,
                            str(d.get("tn") or ""),
                        ]
                        row_buffer.append(row)

        except websockets.exceptions.ConnectionClosed as exc:
            code = getattr(exc, "code", None)
            print(f"[WS_CLOSED] code={code} reason={exc}", flush=True)
            if code in (4401, 4403, 4408):
                print("[STOP] Non-recoverable/takeover close code received.", flush=True)
                break
        except Exception as exc:
            print(f"[WS_ERROR] {exc}", flush=True)

        if stop_requested or datetime.datetime.now(WIB) >= hard_stop_dt:
            break

        delay = backoff_list[min(attempt, len(backoff_list) - 1)]
        attempt += 1
        print(f"[RECONNECT] Sleeping {delay}s before retry #{attempt}...", flush=True)
        await asyncio.sleep(delay)

    flush_batch(ws, row_buffer, seen_keys)
    print(f"[DONE] Session {session_label} collector finished cleanly.", flush=True)


if __name__ == "__main__":
    asyncio.run(run_collector())
