import gzip
import json
import os
import queue
import threading
import time
from collections import defaultdict, deque
from decimal import Decimal, ROUND_FLOOR

import requests
import websocket
from flask import Flask, jsonify, request
from libsql_client import create_client_sync

# ============================================================
# TURSO DATABASE & AUTO-TABLE INITIALIZATION
# ============================================================

TURSO_DATABASE_URL = os.environ.get("TURSO_DATABASE_URL")
TURSO_AUTH_TOKEN = os.environ.get("TURSO_AUTH_TOKEN")

if not TURSO_DATABASE_URL or not TURSO_AUTH_TOKEN:
    print("[TURSO] Environment variables missing")

turso_write_queue = queue.Queue()
turso_worker_started = False
turso_worker_lock = threading.Lock()
turso_client = None
last_turso_cleanup = 0

app = Flask(__name__)


def init_turso_table():
    if not TURSO_DATABASE_URL or not TURSO_AUTH_TOKEN:
        return
    try:
        with create_client_sync(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN) as client:
            client.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT,
                    tf TEXT,
                    time INTEGER,
                    open REAL,
                    high REAL,
                    low REAL,
                    close REAL,
                    delta REAL,
                    totalVol REAL,
                    buyVol REAL,
                    sellVol REAL,
                    trades INTEGER,
                    poc REAL,
                    pocVol REAL,
                    vah REAL,
                    val REAL,
                    valueAreaVol REAL,
                    footprint TEXT,
                    PRIMARY KEY (symbol, tf, time)
                )
            """)
            print("[TURSO] Candles table verified/created successfully.")
    except Exception as e:
        print(f"[TURSO] Table initialization failed: {e}")


# ============================================================
# CONFIG (4 OPTIMIZED SYMBOLS FOR RENDER FREE TIER)
# ============================================================

SYMBOLS = [
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "XRPUSDT",
]

TIMEFRAMES = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}

ROLLING_SECONDS = 12 * 60 * 60  # 12 Hours in RAM (48H stays in Turso DB)

PRICE_STEP = {
    "BTCUSDT": 1.0,
    "ETHUSDT": 0.1,
    "SOLUSDT": 0.01,
    "XRPUSDT": 0.0001,
}

# ============================================================
# MEMORY & LOCKS
# ============================================================

lock = threading.RLock()
collector_start_lock = threading.Lock()
snapshot_ws_lock = threading.Lock()

candles = {
    symbol: {timeframe: deque() for timeframe in TIMEFRAMES}
    for symbol in SYMBOLS
}

current_candles = {
    symbol: {timeframe: None for timeframe in TIMEFRAMES}
    for symbol in SYMBOLS
}

collector_state = {
    "status": "starting",
    "connected": False,
    "trade_stream_connected": False,
    "depth_stream_connected": False,
    "trade_stream_error": None,
    "depth_stream_error": None,
    "error": None,
    "started_at": None,
    "last_message_at": None,
    "raw_message_count": 0,
    "trade_message_count": 0,
    "invalid_message_count": 0,
}

last_trade = {
    symbol: {"time": None, "price": None, "quantity": None}
    for symbol in SYMBOLS
}

orderbook = {
    symbol: {
        "bids": {},
        "asks": {},
        "last_update_id": None,
        "initialized": False,
        "resyncing": False,
        "_init_worker_active": False,
        "buffer": deque(maxlen=1500),
        "liquidity_history": deque(maxlen=3500),
        "liquidity_lots": {
            "bid": defaultdict(deque),
            "ask": defaultdict(deque),
        },
        "trade_match_index": defaultdict(deque),
        "liquidity_match_index": defaultdict(deque),
        "last_depth_event_time": None,
        "last_depth_update_id": None,
        "sequence_errors": 0,
        "resync_count": 0,
    }
    for symbol in SYMBOLS
}

collector_thread = None


# ============================================================
# STARTUP HYDRATION (LOAD PAST 12H FROM TURSO TO RAM)
# ============================================================

def heal_recent_candles_via_ws():
    """Runs ONLY ONCE on server startup to heal any deploy OHLC gaps from Binance Futures WS!"""
    ws = None
    try:
        ws = websocket.create_connection("wss://ws-fapi.binance.com/ws-fapi/v1", timeout=6)
        ws.settimeout(4)
        req_id = 100
        for sym in SYMBOLS:
            for tf, sec in TIMEFRAMES.items():
                req_id += 1
                ws.send(json.dumps({
                    "id": req_id,
                    "method": "klines",
                    "params": {"symbol": sym, "interval": tf, "limit": 8}
                }))
                raw = ws.recv()
                if not raw:
                    continue
                resp = json.loads(raw)
                klines = resp.get("result")
                if not isinstance(klines, list):
                    continue

                now_bucket = floor_timestamp(now_ms(), sec)
                with lock:
                    existing_map = {c["start"]: c for c in candles[sym][tf]}
                    if current_candles[sym][tf] is not None:
                        existing_map[current_candles[sym][tf]["start"]] = current_candles[sym][tf]

                    for k in klines:
                        k_start = int(k[0])
                        k_o, k_h, k_l, k_c = float(k[1]), float(k[2]), float(k[3]), float(k[4])
                        k_vol = float(k[5])
                        k_trades = int(k[8])
                        k_buy = float(k[9])
                        k_sell = max(0.0, k_vol - k_buy)
                        k_delta = k_buy - k_sell

                        if k_start in existing_map:
                            c_obj = existing_map[k_start]
                            c_obj["open"] = k_o
                            c_obj["high"] = max(float(c_obj.get("high", k_h)), k_h)
                            c_obj["low"] = min(float(c_obj.get("low", k_l)), k_l)
                            c_obj["close"] = k_c
                            if k_vol > float(c_obj.get("volume", 0.0)):
                                c_obj["volume"] = k_vol
                                c_obj["buy_volume"] = k_buy
                                c_obj["sell_volume"] = k_sell
                                c_obj["delta"] = k_delta
                                c_obj["trades"] = max(int(c_obj.get("trades", 0)), k_trades)
                        elif k_start == now_bucket and current_candles[sym][tf] is None:
                            current_candles[sym][tf] = {
                                "symbol": sym,
                                "timeframe": tf,
                                "start": k_start,
                                "end": k_start + sec * 1000,
                                "open": k_o,
                                "high": k_h,
                                "low": k_l,
                                "close": k_c,
                                "volume": k_vol,
                                "buy_volume": k_buy,
                                "sell_volume": k_sell,
                                "delta": k_delta,
                                "trades": k_trades,
                                "footprint": {},
                            }
        print("[HEALER] Boot OHLC sync complete.")
    except Exception as e:
        print(f"[HEALER] WS Kline sync skipped: {e}")
    finally:
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass


def load_historical_candles_from_turso():
    if not TURSO_DATABASE_URL or not TURSO_AUTH_TOKEN:
        return
    try:
        cutoff = int(time.time() * 1000) - (ROLLING_SECONDS * 1000)
        with create_client_sync(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN) as client:
            res = client.execute(
                "SELECT symbol, tf, time, open, high, low, close, delta, totalVol, buyVol, sellVol, trades, poc, pocVol, vah, val, valueAreaVol, footprint FROM candles WHERE time >= ? ORDER BY time ASC",
                (cutoff,)
            )
            loaded_count = 0
            with lock:
                for row in res.rows:
                    sym, tf, t, o, h, l, c, delta, t_vol, b_vol, s_vol, trades, poc, poc_vol, vah, val, va_vol, fp_json = row
                    if sym not in candles or tf not in candles[sym]:
                        continue
                    try:
                        fp_list = json.loads(fp_json) if fp_json else []
                        step = PRICE_STEP.get(sym, 1.0)
                        margin = step * 30
                        fp_dict = {
                            str(item["price"]): item
                            for item in fp_list
                            if (l - margin) <= float(item.get("price", 0)) <= (h + margin)
                        }
                    except Exception:
                        fp_dict = {}

                    candle_obj = {
                        "symbol": sym,
                        "timeframe": tf,
                        "start": t,
                        "end": t + TIMEFRAMES[tf] * 1000,
                        "open": o,
                        "high": h,
                        "low": l,
                        "close": c,
                        "volume": t_vol,
                        "buy_volume": b_vol,
                        "sell_volume": s_vol,
                        "delta": delta,
                        "trades": trades,
                        "poc": poc,
                        "poc_volume": poc_vol,
                        "vah": vah,
                        "val": val,
                        "value_area_volume": va_vol,
                        "footprint": fp_dict,
                    }
                    candles[sym][tf].append(candle_obj)
                    loaded_count += 1
            print(f"[TURSO] Successfully hydrated {loaded_count} historical candles into RAM.")
        threading.Thread(target=heal_recent_candles_via_ws, name="ws-kline-healer", daemon=True).start()
    except Exception as e:
        print(f"[TURSO] Hydration failed: {e}")


# ============================================================
# HELPERS, REAL-TIME SPOT/PERP, LIQUIDATIONS & FOOTPRINT
# ============================================================

def now_ms():
    return int(time.time() * 1000)


def floor_timestamp(ts, seconds):
    return int(ts // (seconds * 1000)) * (seconds * 1000)


def round_price_to_step(price, step):
    try:
        price_decimal = Decimal(str(price))
        step_decimal = Decimal(str(step))
        if not price_decimal.is_finite() or not step_decimal.is_finite() or step_decimal <= 0:
            return float(price)
        bucket_count = (price_decimal / step_decimal).to_integral_value(rounding=ROUND_FLOOR)
        return float(bucket_count * step_decimal)
    except Exception:
        return float(price)


rolling_lot_tracker = {"BTCUSDT": 0.04, "ETHUSDT": 0.40, "SOLUSDT": 4.0, "XRPUSDT": 800.0}
rolling_book_depth_tracker = {"BTCUSDT": 1.2, "ETHUSDT": 10.0, "SOLUSDT": 60.0, "XRPUSDT": 12000.0}
last_liq_finalize_ms = {sym: 0 for sym in SYMBOLS}
last_dom_decay_ms = {sym: 0 for sym in SYMBOLS}

spot_flow = {sym: {"trades": deque(maxlen=3500), "cvd_5m": 0.0, "price": None} for sym in SYMBOLS}
perp_flow = {sym: {"trades": deque(maxlen=3500), "cvd_5m": 0.0} for sym in SYMBOLS}
liq_feed = {sym: deque(maxlen=100) for sym in SYMBOLS}


def _update_5m_cvd(store, sym, t_ms, signed_q, px=None):
    st = store[sym]
    q = st["trades"]
    q.append((t_ms, signed_q))
    if px is not None:
        st["price"] = px
    cut = t_ms - 300000
    while q and q[0][0] < cut:
        q.popleft()
    st["cvd_5m"] = round(sum(x[1] for x in q), 3)


dom_raw_telemetry = {sym: defaultdict(lambda: {
    "w_buy": 0.0, "w_sell": 0.0, "r_buy": 0.0, "r_sell": 0.0,
    "ms_bid_add": 0.0, "ms_ask_add": 0.0,
    "flash_bid_pull": 0.0, "flash_ask_pull": 0.0,
    "aged_bid_pull": 0.0, "aged_ask_pull": 0.0,
    "aged_bid_exec": 0.0, "aged_ask_exec": 0.0,
    "iceberg_bid": 0.0, "iceberg_ask": 0.0,
    "peak_bid": 0.0, "peak_ask": 0.0, "ts": 0
}) for sym in SYMBOLS}

ms_engine_state = {
    sym: {
        "ticks": deque(maxlen=160),
        "ms_delta": 0.0,
        "accel_1s": 0.0,
        "peak_burst": 0.0,
        "state": "NEU",
        "dir_label": "NEU",
        "updated_ms": 0,
    }
    for sym in SYMBOLS
}


def create_empty_candle(symbol, timeframe, start, open_price):
    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "start": start,
        "end": start + TIMEFRAMES[timeframe] * 1000,
        "open": open_price,
        "high": open_price,
        "low": open_price,
        "close": open_price,
        "volume": 0.0,
        "buy_volume": 0.0,
        "sell_volume": 0.0,
        "delta": 0.0,
        "trades": 0,
        "footprint": {},
    }


def add_trade_to_candle(candle, price, quantity, is_buyer_maker, price_level=None):
    candle["high"] = max(candle["high"], price)
    candle["low"] = min(candle["low"], price)
    candle["close"] = price
    candle["volume"] += quantity
    candle["trades"] += 1

    symbol = candle["symbol"]
    step = PRICE_STEP[symbol]
    if price_level is None:
        price_level = round_price_to_step(price, step)
    key = str(price_level)

    level = candle["footprint"].get(key)
    if level is None:
        level = {
            "price": price_level,
            "buy": 0.0,
            "sell": 0.0,
            "delta": 0.0,
            "volume": 0.0,
            "trades": 0,
            "pulled_qty": 0.0,
            "bid_pulled": 0.0,
            "ask_pulled": 0.0,
            "status": "NORMAL",
        }
        candle["footprint"][key] = level

    if is_buyer_maker:
        candle["sell_volume"] += quantity
        level["sell"] += quantity
    else:
        candle["buy_volume"] += quantity
        level["buy"] += quantity

    candle["delta"] = candle["buy_volume"] - candle["sell_volume"]
    level["volume"] += quantity
    level["trades"] += 1
    level["delta"] = level["buy"] - level["sell"]

    # Real-Time Institutional Iceberg Reload Detection (1.85x visible book)
    if candle["timeframe"] == "1m":
        d_raw = dom_raw_telemetry[symbol]
        d_cell = d_raw[price_level]
        d_cell["ts"] = now_ms()
        ice_min_vol = max(rolling_book_depth_tracker.get(symbol, 1.0) * 1.9, rolling_lot_tracker.get(symbol, 0.04) * 14.0)
        if is_buyer_maker:
            d_cell["r_sell"] += quantity
            c_sell_exec = sum(
                (d_raw.get(round_price_to_step(price_level + k * step, step)) or {}).get("r_sell", 0.0)
                for k in (-1, 0, 1)
            )
            c_peak_bid = sum(
                (d_raw.get(round_price_to_step(price_level + k * step, step)) or {}).get("peak_bid", 0.0)
                for k in (-1, 0, 1)
            )
            if c_peak_bid > 0 and c_sell_exec >= ice_min_vol and c_sell_exec > c_peak_bid * 1.85:
                d_cell["iceberg_bid"] = round(c_sell_exec - c_peak_bid, 4)
        else:
            d_cell["r_buy"] += quantity
            c_buy_exec = sum(
                (d_raw.get(round_price_to_step(price_level + k * step, step)) or {}).get("r_buy", 0.0)
                for k in (-1, 0, 1)
            )
            c_peak_ask = sum(
                (d_raw.get(round_price_to_step(price_level + k * step, step)) or {}).get("peak_ask", 0.0)
                for k in (-1, 0, 1)
            )
            if c_peak_ask > 0 and c_buy_exec >= ice_min_vol and c_buy_exec > c_peak_ask * 1.85:
                d_cell["iceberg_ask"] = round(c_buy_exec - c_peak_ask, 4)


def stamp_liquidity_event_to_active_candles(symbol, price_str, side, pulled_qty, old_book_qty, status_str):
    step = PRICE_STEP.get(symbol, 1.0)
    try:
        p_float = float(price_str)
    except Exception:
        return
    bucket_price = round_price_to_step(p_float, step)
    key = str(bucket_price)
    max_distance = step * 18.0

    with lock:
        live_px = last_trade.get(symbol, {}).get("price")
        if live_px is None or abs(bucket_price - float(live_px)) > max_distance:
            return

        for tf in TIMEFRAMES.keys():
            curr = current_candles[symbol][tf]
            if curr is not None and "footprint" in curr:
                if bucket_price > curr["high"] + step * 10.0 or bucket_price < curr["low"] - step * 10.0:
                    continue

                level = curr["footprint"].get(key)
                if level is None:
                    level = {
                        "price": bucket_price,
                        "buy": 0.0,
                        "sell": 0.0,
                        "delta": 0.0,
                        "volume": 0.0,
                        "trades": 0,
                        "pulled_qty": 0.0,
                        "bid_pulled": 0.0,
                        "ask_pulled": 0.0,
                        "max_book_seen": 0.0,
                        "status": "NORMAL",
                    }
                    curr["footprint"][key] = level

                if pulled_qty > 0.0:
                    p_val = float(pulled_qty)
                    peak_seen = max(float(level.get("max_book_seen", 0.0)), float(old_book_qty), p_val)
                    level["max_book_seen"] = peak_seen
                    max_allowed_pull = peak_seen * 1.30

                    if str(side).lower() == "bid":
                        new_bp = min(float(level.get("bid_pulled", 0.0)) + p_val, max_allowed_pull)
                        level["bid_pulled"] = round(new_bp, 4)
                    else:
                        new_ap = min(float(level.get("ask_pulled", 0.0)) + p_val, max_allowed_pull)
                        level["ask_pulled"] = round(new_ap, 4)

                    level["pulled_qty"] = round(level["bid_pulled"] + level["ask_pulled"], 4)

                if status_str in ("LIQUIDITY_PULLED", "HEAVY ABSORPTION", "PARTIAL_EXECUTION_PULL"):
                    level["status"] = status_str


# ============================================================
# BINANCE FUTURES SNAPSHOT (WS API)
# ============================================================

ORDERBOOK_SNAPSHOT_LIMIT = 1000


def fetch_orderbook_snapshot_ws(symbol):
    SNAPSHOT_DEADLINE = 20
    SOCKET_TIMEOUT = 6
    ws = None
    try:
        ws = websocket.create_connection("wss://ws-fapi.binance.com/ws-fapi/v1", timeout=SOCKET_TIMEOUT)
        ws.settimeout(SOCKET_TIMEOUT)
        request_id = int(time.time() * 1000) % 1000000000
        ws.send(json.dumps({
            "id": request_id,
            "method": "depth",
            "params": {"symbol": symbol, "limit": ORDERBOOK_SNAPSHOT_LIMIT},
        }))

        deadline = time.time() + SNAPSHOT_DEADLINE
        while time.time() < deadline:
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            ws.settimeout(min(SOCKET_TIMEOUT, max(0.5, remaining)))
            try:
                raw = ws.recv()
            except websocket.WebSocketTimeoutException:
                continue
            except Exception:
                return None
            if not raw:
                continue
            response = json.loads(raw)
            if response.get("id") != request_id:
                continue
            if response.get("status") != 200:
                return None
            result = response.get("result")
            if isinstance(result, dict) and result.get("lastUpdateId") is not None:
                return result
            return None
        return None
    except Exception:
        return None
    finally:
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass


# ============================================================
# EXECUTION MATCHING & FIFO/LIFO ACCOUNTING
# ============================================================

def finalize_liquidity_records(symbol, current_time_ms=None):
    if symbol not in orderbook:
        return 0
    has_event_time = current_time_ms is not None
    if current_time_ms is None:
        current_time_ms = now_ms()

    state = orderbook[symbol]
    history = state["liquidity_history"]
    finalized_count = 0

    for record in history:
        if not isinstance(record, dict) or record.get("finalized"):
            continue
        record_time = int(record.get("time", current_time_ms))
        if current_time_ms - record_time < 450:
            continue

        reduced_qty = float(record.get("reduced_qty", 0.0))
        executed_qty = min(float(record.get("executed_qty", 0.0)), reduced_qty)
        total_unmatched_qty = max(0.0, reduced_qty - executed_qty)
        aged_unmatched_raw = float(record.get("aged_unmatched_qty", 0.0))
        aged_consumed_qty = float(record.get("aged_consumed_qty", 0.0))

        pulled_qty = min(max(0.0, aged_unmatched_raw), total_unmatched_qty)
        pull_pct = (pulled_qty / aged_consumed_qty) if aged_consumed_qty > 0 else 0.0

        record["executed_qty"] = round(executed_qty, 8)
        record["unmatched_qty"] = round(total_unmatched_qty, 8)
        record["pulled_qty"] = round(pulled_qty, 8)
        record["pull_pct"] = round(pull_pct, 4)
        record["finalized"] = True

        if reduced_qty <= 0:
            record["status"] = "NO_REDUCTION"
        elif executed_qty >= reduced_qty * 0.7:
            record["status"] = "HEAVY ABSORPTION"
        elif pulled_qty > 0 and pull_pct >= 0.65:
            record["status"] = "LIQUIDITY_PULLED"
        elif executed_qty > 0 and pulled_qty > 0:
            record["status"] = "PARTIAL_EXECUTION_PULL"
        else:
            record["status"] = "UNCONFIRMED_REDUCTION"

        if pulled_qty > 0.0 and record["status"] != "HEAVY ABSORPTION":
            stamp_liquidity_event_to_active_candles(
                symbol, record.get("price"), record.get("side"),
                pulled_qty, max(aged_consumed_qty, pulled_qty), record["status"],
            )
        finalized_count += 1

    liquidity_index = state.get("liquidity_match_index")
    if isinstance(liquidity_index, dict):
        history_ids = {id(r) for r in history if isinstance(r, dict)}
        for key, records in list(liquidity_index.items()):
            retained = deque(r for r in records if isinstance(r, dict) and id(r) in history_ids and not r.get("finalized"))
            if retained:
                liquidity_index[key] = retained
            else:
                liquidity_index.pop(key, None)

    trade_index = state.get("trade_match_index")
    if isinstance(trade_index, dict):
        trade_cutoff = current_time_ms - 1600 if has_event_time else None
        for key, trades in list(trade_index.items()):
            retained_trades = deque(
                t for t in trades
                if isinstance(t, dict) and float(t.get("remaining_qty", 0.0)) > 1e-12
                and (trade_cutoff is None or int(t.get("time", 0)) >= trade_cutoff)
            )
            if retained_trades:
                trade_index[key] = retained_trades
            else:
                trade_index.pop(key, None)

    return finalized_count


def record_trade_for_execution_matching(symbol, price, quantity, trade_time, is_buyer_maker):
    if symbol not in orderbook:
        return 0.0
    price, quantity, trade_time, is_buyer_maker = float(price), float(quantity), int(trade_time), bool(is_buyer_maker)
    if price <= 0.0 or quantity <= 0.0:
        return 0.0

    state = orderbook[symbol]
    expected_side = "bid" if is_buyer_maker else "ask"
    same_price_key = (expected_side, round(price, 8))

    trade_record = {
        "time": trade_time, "price": price, "quantity": quantity,
        "remaining_qty": quantity, "is_buyer_maker": is_buyer_maker,
    }
    state["trade_match_index"][same_price_key].append(trade_record)
    matched_total = 0.0
    epsilon = 1e-12

    for liquidity in state["liquidity_match_index"].get(same_price_key, ()):
        if trade_record["remaining_qty"] <= epsilon:
            break
        if liquidity.get("finalized"):
            continue
        reduced_qty = float(liquidity.get("reduced_qty", 0.0))
        executed_qty = float(liquidity.get("executed_qty", 0.0))
        remaining_reduction = max(0.0, reduced_qty - executed_qty)
        if remaining_reduction <= epsilon:
            continue
        td = trade_time - int(liquidity.get("time", trade_time))
        if td < -300 or td > 1500 or abs(float(liquidity.get("price", price)) - price) > 1e-6:
            continue
        matched_qty = min(max(0.0, float(trade_record["remaining_qty"])), remaining_reduction)
        if matched_qty <= epsilon:
            continue
        new_executed = min(reduced_qty, executed_qty + matched_qty)
        actual_matched = max(0.0, new_executed - executed_qty)
        liquidity["executed_qty"] = new_executed
        liquidity["unmatched_qty"] = max(0.0, reduced_qty - new_executed)
        liquidity["aged_unmatched_qty"] = max(0.0, float(liquidity.get("aged_unmatched_qty", 0.0)) - actual_matched)
        liquidity["aged_executed_qty"] = float(liquidity.get("aged_executed_qty", 0.0)) + actual_matched
        trade_record["remaining_qty"] = max(0.0, float(trade_record["remaining_qty"]) - actual_matched)
        matched_total += actual_matched

    return matched_total


def match_trade_to_liquidity_reduction(symbol, liquidity_side, liquidity_price, reduced_qty, reduction_time):
    if symbol not in orderbook:
        return 0.0
    lp, rq, rt = float(liquidity_price), float(reduced_qty), int(reduction_time)
    if lp <= 0 or rq <= 0:
        return 0.0
    expected_maker = (liquidity_side == "bid")
    trades_at = orderbook[symbol]["trade_match_index"].get((liquidity_side, round(lp, 8)), ())
    matched_qty = 0.0
    for trade in trades_at:
        if matched_qty >= rq:
            break
        rem = float(trade.get("remaining_qty", 0.0))
        if rem <= 1e-12 or bool(trade.get("is_buyer_maker")) != expected_maker:
            continue
        td = int(trade.get("time", 0)) - rt
        if td < -300 or td > 1500:
            continue
        take = min(rem, rq - matched_qty)
        if take <= 1e-12:
            continue
        trade["remaining_qty"] = max(0.0, rem - take)
        matched_qty += take
    return matched_qty


# ============================================================
# ORDERBOOK EVENT APPLICATION (EXACT 1s DECAY & SPOOF/PULL)
# ============================================================

def apply_orderbook_event(symbol, event):
    state = orderbook[symbol]
    event_update_id = int(event["u"])
    event_time = int(event.get("E", now_ms()))

    if event_time - last_liq_finalize_ms.get(symbol, 0) >= 250:
        last_liq_finalize_ms[symbol] = event_time
        finalize_liquidity_records(symbol, event_time)

    liquidity_index = state["liquidity_match_index"]
    step = PRICE_STEP.get(symbol, 1.0)
    live_px = last_trade.get(symbol, {}).get("price")
    dom_raw = dom_raw_telemetry[symbol]

    dyn_book_avg = rolling_book_depth_tracker.get(symbol, 1.0)
    ms_flash_gate = max(dyn_book_avg * 0.10, rolling_lot_tracker.get(symbol, 0.04) * 0.6)
    aged_10s_gate = max(dyn_book_avg * 0.22, rolling_lot_tracker.get(symbol, 0.04) * 1.6)
    MIN_WALL_AGE_MS = 10000

    # Exact 1-second timestamp decay (Flash Spoofs clear fast, Icebergs & 10s Walls stay clean)
    if event_time - last_dom_decay_ms.get(symbol, 0) >= 1000 and dom_raw:
        steps = min(5, max(1, (event_time - last_dom_decay_ms.get(symbol, 0)) // 1000))
        last_dom_decay_ms[symbol] = event_time
        fast_f = 0.72 ** steps
        slow_f = 0.975 ** steps
        cutoff_ts = event_time - 90000
        for k_px, v_obj in list(dom_raw.items()):
            if v_obj["ts"] > 0 and v_obj["ts"] < cutoff_ts:
                dom_raw.pop(k_px, None)
            else:
                for k_f in ("ms_bid_add", "ms_ask_add", "flash_bid_pull", "flash_ask_pull"):
                    v_obj[k_f] = round(float(v_obj.get(k_f, 0.0)) * fast_f, 4)
                for k_s in (
                    "aged_bid_pull", "aged_ask_pull", "aged_bid_exec", "aged_ask_exec",
                    "iceberg_bid", "iceberg_ask", "w_buy", "w_sell", "r_buy", "r_sell",
                    "peak_bid", "peak_ask"
                ):
                    v_obj[k_s] = round(float(v_obj.get(k_s, 0.0)) * slow_f, 4)

    tick_bid_add = 0.0
    tick_ask_add = 0.0
    tick_bid_pull = 0.0
    tick_ask_pull = 0.0

    def process_side(side, event_levels, book):
        nonlocal dyn_book_avg, tick_bid_add, tick_ask_add, tick_bid_pull, tick_ask_pull
        is_bid = (side == "bid")
        for price, quantity in event_levels:
            price = str(price)
            p_flt = float(price)
            new_quantity = float(quantity)
            old_quantity = float(book.get(price, 0.0))
            added_qty = max(new_quantity - old_quantity, 0.0)
            reduced_qty = max(old_quantity - new_quantity, 0.0)

            if new_quantity == 0.0:
                book.pop(price, None)
            else:
                book[price] = new_quantity

            b_px = round_price_to_step(p_flt, step)
            near_live = (live_px is None) or (abs(b_px - float(live_px)) <= step * 35.0)
            near_active_zone = (live_px is None) or (abs(b_px - float(live_px)) <= step * 16.0)

            if near_live and new_quantity > 0:
                capped_q = min(new_quantity, dyn_book_avg * 3.5)
                dyn_book_avg = (dyn_book_avg * 0.998) + (capped_q * 0.002)
                rolling_book_depth_tracker[symbol] = dyn_book_avg

            d_cell = dom_raw[b_px] if near_live else None
            if d_cell is not None:
                d_cell["ts"] = event_time
                if is_bid:
                    d_cell["peak_bid"] = max(d_cell["peak_bid"], new_quantity, old_quantity)
                else:
                    d_cell["peak_ask"] = max(d_cell["peak_ask"], new_quantity, old_quantity)

            lots = state["liquidity_lots"][side][price]

            if added_qty > 1e-8:
                lots.append({
                    "original_qty": added_qty, "remaining_qty": added_qty,
                    "time": event_time, "origin": "depth_add", "update_id": event_update_id,
                })
                if d_cell is not None:
                    if is_bid:
                        d_cell["ms_bid_add"] = round(d_cell["ms_bid_add"] + added_qty, 4)
                    else:
                        d_cell["ms_ask_add"] = round(d_cell["ms_ask_add"] + added_qty, 4)
                if near_active_zone and added_qty >= ms_flash_gate:
                    cap_add = min(added_qty, dyn_book_avg * 6.0)
                    if is_bid:
                        tick_bid_add += cap_add
                    else:
                        tick_ask_add += cap_add

            aged_consumed_qty = aged_executed_qty = aged_unmatched_qty = flash_unmatched_qty = 0.0

            if reduced_qty > 1e-8:
                executed_qty = min(max(float(match_trade_to_liquidity_reduction(symbol, side, price, reduced_qty, event_time)), 0.0), reduced_qty)
                canceled_qty = max(reduced_qty - executed_qty, 0.0)

                rem_exec = executed_qty
                while rem_exec > 1e-12 and lots:
                    oldest_lot = lots[0]
                    lot_rem = float(oldest_lot.get("remaining_qty", 0.0))
                    if lot_rem <= 1e-12:
                        lots.popleft()
                        continue
                    take = min(lot_rem, rem_exec)
                    oldest_lot["remaining_qty"] = max(0.0, lot_rem - take)
                    lot_age = max(0, event_time - int(oldest_lot.get("time", event_time)))
                    if lot_age >= MIN_WALL_AGE_MS or oldest_lot.get("origin") == "snapshot":
                        aged_consumed_qty += take
                        aged_executed_qty += take
                    rem_exec -= take
                    if oldest_lot["remaining_qty"] <= 1e-12:
                        lots.popleft()

                rem_cancel = canceled_qty
                while rem_cancel > 1e-12 and lots:
                    newest_lot = lots[-1]
                    lot_rem = float(newest_lot.get("remaining_qty", 0.0))
                    if lot_rem <= 1e-12:
                        lots.pop()
                        continue
                    take = min(lot_rem, rem_cancel)
                    newest_lot["remaining_qty"] = max(0.0, lot_rem - take)
                    lot_age = max(0, event_time - int(newest_lot.get("time", event_time)))
                    if lot_age >= MIN_WALL_AGE_MS or newest_lot.get("origin") == "snapshot":
                        if canceled_qty >= aged_10s_gate:
                            aged_consumed_qty += take
                            aged_unmatched_qty += take
                    else:
                        if canceled_qty >= ms_flash_gate:
                            flash_unmatched_qty += take
                    rem_cancel -= take
                    if newest_lot["remaining_qty"] <= 1e-12:
                        lots.pop()

                if rem_cancel > 1e-8 and canceled_qty >= ms_flash_gate:
                    flash_unmatched_qty += rem_cancel
                if not lots:
                    state["liquidity_lots"][side].pop(price, None)

                if d_cell is not None:
                    if is_bid:
                        d_cell["flash_bid_pull"] = round(d_cell["flash_bid_pull"] + flash_unmatched_qty, 4)
                        if aged_executed_qty > 0:
                            d_cell["aged_bid_exec"] = round(d_cell["aged_bid_exec"] + aged_executed_qty, 4)
                    else:
                        d_cell["flash_ask_pull"] = round(d_cell["flash_ask_pull"] + flash_unmatched_qty, 4)
                        if aged_executed_qty > 0:
                            d_cell["aged_ask_exec"] = round(d_cell["aged_ask_exec"] + aged_executed_qty, 4)

                if near_active_zone and flash_unmatched_qty > 0:
                    cap_pull = min(flash_unmatched_qty, dyn_book_avg * 6.0)
                    if is_bid:
                        tick_bid_pull += cap_pull
                    else:
                        tick_ask_pull += cap_pull

                if aged_unmatched_qty >= aged_10s_gate and (live_px is None or abs(b_px - float(live_px)) <= step * 18.0):
                    if d_cell is not None:
                        if is_bid:
                            d_cell["aged_bid_pull"] = round(d_cell["aged_bid_pull"] + aged_unmatched_qty, 4)
                        else:
                            d_cell["aged_ask_pull"] = round(d_cell["aged_ask_pull"] + aged_unmatched_qty, 4)

                    liquidity_record = {
                        "time": event_time, "update_id": event_update_id, "side": side, "price": price,
                        "reduced_qty": reduced_qty, "executed_qty": executed_qty, "unmatched_qty": canceled_qty,
                        "aged_consumed_qty": aged_consumed_qty, "aged_executed_qty": aged_executed_qty,
                        "aged_unmatched_qty": aged_unmatched_qty, "pulled_qty": 0.0, "pull_pct": 0.0,
                        "finalized": False, "status": "reduction_pending",
                    }
                    state["liquidity_history"].append(liquidity_record)
                    liquidity_index[(side, round(p_flt, 8))].append(liquidity_record)
            elif not lots:
                state["liquidity_lots"][side].pop(price, None)

    process_side("bid", event.get("b", []), state["bids"])
    process_side("ask", event.get("a", []), state["asks"])

    ms_st = ms_engine_state[symbol]
    ticks_q = ms_st["ticks"]
    tick_net = (tick_bid_add - tick_bid_pull) - (tick_ask_add - tick_ask_pull)
    cur_px_val = float(live_px) if live_px is not None else 0.0
    if abs(tick_net) > 1e-6 or not ticks_q:
        ticks_q.append((event_time, tick_net, cur_px_val))

    win_cutoff = event_time - 3500
    while ticks_q and ticks_q[0][0] < win_cutoff:
        ticks_q.popleft()

    win_ms_delta = recent_1s_delta = peak_burst = 0.0
    cut_1s = event_time - 1100
    for t_ms, t_net, _ in ticks_q:
        win_ms_delta += t_net
        if t_ms >= cut_1s:
            recent_1s_delta += t_net
        if abs(t_net) > abs(peak_burst):
            peak_burst = t_net

    px_drift = (cur_px_val - ticks_q[0][2]) if (len(ticks_q) >= 2 and ticks_q[0][2] > 0 and cur_px_val > 0) else 0.0
    sig_thresh = max(dyn_book_avg * 0.85, rolling_lot_tracker.get(symbol, 0.04) * 5.0)

    ms_dir_state, ms_dir_label = "NEU", "⚪MS:NEU"
    if win_ms_delta >= sig_thresh:
        if px_drift < -step * 0.5 and recent_1s_delta > sig_thresh * 0.35:
            ms_dir_state, ms_dir_label = "BULL", "🛡️MS:BEAR-TRAP(BID-RELOAD)"
        elif recent_1s_delta >= -sig_thresh * 0.25:
            ms_dir_state, ms_dir_label = "BULL", "🟢MS:BULL-DRIVE"
    elif win_ms_delta <= -sig_thresh:
        if px_drift > step * 0.5 and recent_1s_delta < -sig_thresh * 0.35:
            ms_dir_state, ms_dir_label = "BEAR", "🎭MS:BULL-TRAP(ASK-CAP)"
        elif recent_1s_delta <= sig_thresh * 0.25:
            ms_dir_state, ms_dir_label = "BEAR", "🔴MS:BEAR-DRIVE"

    ms_st.update({
        "ms_delta": round(win_ms_delta, 3), "accel_1s": round(recent_1s_delta, 3),
        "peak_burst": round(peak_burst, 3), "state": ms_dir_state,
        "dir_label": ms_dir_label, "updated_ms": event_time,
    })
    state["last_update_id"] = event_update_id
    state["last_depth_update_id"] = event_update_id
    state["last_depth_event_time"] = now_ms()


# ============================================================
# ORDERBOOK INITIALIZATION & BUFFER AUTO-CATCHUP
# ============================================================

def initialize_orderbook(symbol):
    with lock:
        state = orderbook[symbol]
        if state.get("_init_worker_active", False):
            return False
        state["_init_worker_active"] = True
        state["initialized"] = False
        state["resyncing"] = True

    attempt = 0
    snapshot = snapshot_id = snapshot_bids = snapshot_asks = bridge_started = None

    try:
        while True:
            with lock:
                if not collector_state.get("depth_stream_connected", False):
                    return False

            if snapshot is None:
                attempt += 1
                with snapshot_ws_lock:
                    with lock:
                        if not collector_state.get("depth_stream_connected", False):
                            return False
                    new_snapshot = fetch_orderbook_snapshot_ws(symbol)

                if not isinstance(new_snapshot, dict):
                    time.sleep(min(0.5 * (2 ** min(attempt - 1, 4)), 5.0))
                    continue

                try:
                    snapshot_id = int(new_snapshot["lastUpdateId"])
                    snapshot_bids = {str(p): float(q) for p, q in new_snapshot.get("bids", []) if float(q) > 0}
                    snapshot_asks = {str(p): float(q) for p, q in new_snapshot.get("asks", []) if float(q) > 0}
                    snapshot = new_snapshot
                    bridge_started = time.monotonic()
                except Exception:
                    snapshot = None
                    time.sleep(1.0)
                    continue

            target_id = snapshot_id + 1
            restart_fresh = False

            while True:
                with lock:
                    state = orderbook[symbol]
                    if not collector_state.get("depth_stream_connected", False):
                        return False
                    while state["buffer"] and int(state["buffer"][0]["u"]) <= snapshot_id:
                        state["buffer"].popleft()

                    events = list(state["buffer"])
                    bridge_mode = sequence_error = None
                    if events:
                        first = events[0]
                        fU, fu = int(first["U"]), int(first["u"])
                        fpu = int(first["pu"]) if first.get("pu") is not None else None
                        if fU <= target_id <= fu:
                            bridge_mode = "OVERLAP"
                        elif fpu == snapshot_id:
                            bridge_mode = "PU_CONTINUITY"
                        elif fU > target_id:
                            sequence_error = "FIRST_EVENT_PAST_SNAPSHOT"

                    if bridge_mode is not None:
                        valid_events, previous_u = [], snapshot_id
                        for idx, ev in enumerate(events):
                            ev_u = int(ev["u"])
                            ev_pu = int(ev["pu"]) if ev.get("pu") is not None else None
                            if ev_u <= previous_u:
                                continue
                            if idx > 0 and ev_pu is not None and ev_pu != previous_u:
                                sequence_error = "SEQUENCE_GAP"
                                break
                            valid_events.append(ev)
                            previous_u = ev_u

                        if sequence_error is None:
                            state["bids"] = snapshot_bids.copy()
                            state["asks"] = snapshot_asks.copy()
                            state["liquidity_lots"]["bid"].clear()
                            state["liquidity_lots"]["ask"].clear()
                            snap_time = now_ms()
                            for p, q in snapshot_bids.items():
                                state["liquidity_lots"]["bid"][p].append({"original_qty": q, "remaining_qty": q, "time": snap_time, "origin": "snapshot", "update_id": snapshot_id})
                            for p, q in snapshot_asks.items():
                                state["liquidity_lots"]["ask"][p].append({"original_qty": q, "remaining_qty": q, "time": snap_time, "origin": "snapshot", "update_id": snapshot_id})

                            state["last_update_id"] = snapshot_id
                            for ev in valid_events:
                                apply_orderbook_event(symbol, ev)
                            state["last_update_id"] = previous_u
                            state["last_depth_update_id"] = previous_u
                            state["last_depth_event_time"] = now_ms()
                            state["buffer"].clear()
                            state["initialized"] = True
                            state["resyncing"] = False
                            state["sequence_errors"] = 0
                            return True

                    if sequence_error is not None or ((time.monotonic() - bridge_started) >= 20.0 and events):
                        restart_fresh = True

                if restart_fresh:
                    snapshot = None
                    time.sleep(0.5)
                    break
                time.sleep(0.05)
    finally:
        restart_init = False
        with lock:
            state = orderbook[symbol]
            state["_init_worker_active"] = False
            if state.get("initialized", False):
                state["resyncing"] = False
            elif collector_state.get("depth_stream_connected", False):
                state["resyncing"] = True
                restart_init = True
            else:
                state["resyncing"] = False
        if restart_init:
            threading.Thread(target=initialize_orderbook, args=(symbol,), daemon=True).start()


def handle_depth_update(symbol, event):
    try:
        event_final_id = int(event["u"])
        event_previous_id = int(event["pu"]) if event.get("pu") is not None else None
    except Exception:
        return

    start_initializer = False
    with lock:
        state = orderbook[symbol]
        state["last_depth_event_time"] = now_ms()
        if not state["initialized"]:
            state["buffer"].append(event)
            if not state.get("_init_worker_active", False):
                state["resyncing"] = True
                start_initializer = True
        else:
            previous_u = state.get("last_update_id")
            if previous_u is None or (event_previous_id is not None and event_previous_id != int(previous_u)):
                state["sequence_errors"] += 1
                state["resync_count"] += 1
                state["initialized"] = False
                state["resyncing"] = True
                state["buffer"].clear()
                state["buffer"].append(event)
                start_initializer = not state.get("_init_worker_active", False)
            elif event_final_id > int(previous_u):
                apply_orderbook_event(symbol, event)

    if start_initializer:
        threading.Thread(target=initialize_orderbook, args=(symbol,), daemon=True).start()


# ============================================================
# VALUE AREA, CANDLE FINALIZATION & TURSO PERSISTENCE
# ============================================================

def calculate_value_area(footprint, value_area_percent=0.70):
    if not footprint:
        return None, None, 0.0
    levels = sorted(footprint.values() if isinstance(footprint, dict) else footprint, key=lambda x: x["price"])
    total_volume = sum(level["volume"] for level in levels)
    if total_volume <= 0:
        return None, None, 0.0
    target_volume = total_volume * value_area_percent
    poc_index = max(range(len(levels)), key=lambda i: levels[i]["volume"])
    included = {poc_index}
    value_area_volume = levels[poc_index]["volume"]
    lower, upper = poc_index - 1, poc_index + 1
    while value_area_volume < target_volume:
        lv = levels[lower]["volume"] if lower >= 0 else -1
        uv = levels[upper]["volume"] if upper < len(levels) else -1
        if lv < 0 and uv < 0:
            break
        if uv >= lv:
            included.add(upper)
            value_area_volume += uv
            upper += 1
        else:
            included.add(lower)
            value_area_volume += lv
            lower -= 1
    return max(levels[i]["price"] for i in included), min(levels[i]["price"] for i in included), value_area_volume


def finalize_candle(candle):
    if candle is None:
        return None
    result = dict(candle)
    fp_raw = candle["footprint"]
    footprint = sorted(fp_raw.values() if isinstance(fp_raw, dict) else fp_raw, key=lambda x: x["price"])
    result["footprint"] = footprint
    if footprint:
        poc = max(footprint, key=lambda x: x["volume"])
        result["poc"] = poc["price"]
        result["poc_volume"] = poc["volume"]
    else:
        result["poc"] = None
        result["poc_volume"] = 0.0
    vah, val, va_vol = calculate_value_area(footprint, 0.70)
    result["vah"] = vah
    result["val"] = val
    result["value_area_volume"] = va_vol
    result["value_area_percent"] = 0.70
    return result


def save_candle_to_turso(candle):
    if not TURSO_DATABASE_URL or not TURSO_AUTH_TOKEN:
        return
    try:
        fp_raw = candle.get("footprint", {})
        fp_list = list(fp_raw.values()) if isinstance(fp_raw, dict) else fp_raw
        sql = """
        INSERT OR REPLACE INTO candles (
            symbol, tf, time, open, high, low, close, delta, totalVol,
            buyVol, sellVol, trades, poc, pocVol, vah, val, valueAreaVol, footprint
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        args = (
            candle["symbol"], candle["timeframe"], candle["start"], candle["open"],
            candle["high"], candle["low"], candle["close"], candle["delta"],
            candle["volume"], candle["buy_volume"], candle["sell_volume"],
            candle["trades"], candle.get("poc"), candle.get("poc_volume"),
            candle.get("vah"), candle.get("val"), candle.get("value_area_volume"),
            json.dumps(fp_list, separators=(",", ":")),
        )
        turso_write_queue.put({"sql": sql, "args": args})
    except Exception as e:
        print(f"[TURSO] Queue error: {e}")


def _turso_worker_loop():
    global turso_client
    while True:
        job = turso_write_queue.get()
        try:
            if job is None:
                break
            if turso_client is None:
                turso_client = create_client_sync(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN)
            if job.get("cleanup"):
                cutoff = int(time.time() * 1000) - (48 * 60 * 60 * 1000)
                turso_client.execute("DELETE FROM candles WHERE time < ?", (cutoff,))
            else:
                turso_client.execute(job["sql"], job["args"])
        except Exception as e:
            print(f"[TURSO] Worker error: {e}")
            try:
                if turso_client:
                    turso_client.close()
            except Exception:
                pass
            turso_client = None
        finally:
            turso_write_queue.task_done()


def ensure_turso_worker_started():
    global turso_worker_started
    if turso_worker_started:
        return
    with turso_worker_lock:
        if turso_worker_started:
            return
        init_turso_table()
        load_historical_candles_from_turso()
        threading.Thread(target=_turso_worker_loop, name="turso-worker", daemon=True).start()
        turso_worker_started = True


def store_finished_candle(candle):
    global last_turso_cleanup
    if candle is None:
        return
    symbol, timeframe = candle["symbol"], candle["timeframe"]
    finished = finalize_candle(candle)
    if finished is None:
        return
    with lock:
        candles[symbol][timeframe].append(finished)
        cutoff = (time.time() - ROLLING_SECONDS) * 1000
        while candles[symbol][timeframe] and candles[symbol][timeframe][0]["start"] < cutoff:
            candles[symbol][timeframe].popleft()
    ensure_turso_worker_started()
    save_candle_to_turso(finished)
    now = time.time()
    if now - last_turso_cleanup >= 300 and TURSO_DATABASE_URL and TURSO_AUTH_TOKEN:
        last_turso_cleanup = now
        turso_write_queue.put({"cleanup": True})


# ============================================================
# TRADE, LIQUIDATIONS & SPOT/PERP COLLECTOR
# ============================================================

def process_trade(symbol, price, quantity, trade_time, is_buyer_maker):
    step = PRICE_STEP[symbol]
    price_level = round_price_to_step(price, step)

    with lock:
        record_trade_for_execution_matching(symbol, price, quantity, trade_time, is_buyer_maker)
        rolling_lot_tracker[symbol] = (rolling_lot_tracker.get(symbol, 0.04) * 0.995) + (quantity * 0.005)
        _update_5m_cvd(perp_flow, symbol, trade_time, -quantity if is_buyer_maker else quantity)

        for timeframe, seconds in TIMEFRAMES.items():
            start = floor_timestamp(trade_time, seconds)
            current = current_candles[symbol][timeframe]
            if current is None:
                prev_list = candles[symbol][timeframe]
                open_px = prev_list[-1]["close"] if prev_list and (start - prev_list[-1]["start"] == seconds * 1000) else price
                current = create_empty_candle(symbol, timeframe, start, open_px)
                current_candles[symbol][timeframe] = current
            elif start != current["start"]:
                prev_close = current["close"]
                store_finished_candle(current)
                current = create_empty_candle(symbol, timeframe, start, prev_close)
                current_candles[symbol][timeframe] = current

            add_trade_to_candle(current, price, quantity, is_buyer_maker, price_level)

        last_trade[symbol] = {"time": trade_time, "price": price, "quantity": quantity}


def handle_message(ws, message):
    with lock:
        collector_state["raw_message_count"] += 1
        collector_state["last_message_at"] = now_ms()

    try:
        payload = json.loads(message)
        data = payload.get("data", payload)
        if not isinstance(data, dict):
            return

        if data.get("e") == "forceOrder":
            o = data.get("o") or {}
            l_sym = str(o.get("s", "")).upper()
            if l_sym in SYMBOLS:
                l_px, l_q = float(o.get("p", 0)), float(o.get("q", 0))
                l_type = "LONG" if str(o.get("S", "")).upper() == "SELL" else "SHORT"
                with lock:
                    liq_feed[l_sym].append({"ts": int(data.get("E", now_ms())), "type": l_type, "usd": l_px * l_q})
            return

        symbol = str(data.get("s", "")).upper()
        if symbol not in SYMBOLS:
            stream_name = str(payload.get("stream", ""))
            if stream_name:
                sym_candidate = stream_name.split("@", 1)[0].upper()
                if sym_candidate in SYMBOLS:
                    symbol = sym_candidate
        if symbol not in SYMBOLS:
            return

        event_type = data.get("e")
        if event_type == "depthUpdate" or ("U" in data and "u" in data):
            handle_depth_update(symbol, data)
            return
        if event_type not in ("trade", "aggTrade"):
            return

        price, quantity, trade_time = float(data.get("p", 0)), float(data.get("q", 0)), int(data.get("T", 0))
        if price <= 0 or quantity <= 0 or trade_time <= 0:
            with lock:
                collector_state["invalid_message_count"] += 1
            return

        with lock:
            collector_state["trade_message_count"] += 1
        process_trade(symbol, price, quantity, trade_time, bool(data.get("m", False)))

    except Exception as exc:
        with lock:
            collector_state["invalid_message_count"] += 1
            collector_state["error"] = str(exc)


def collector_loop():
    trade_streams = [f"{s.lower()}@aggTrade" for s in SYMBOLS] + [f"{s.lower()}@forceOrder" for s in SYMBOLS]
    depth_streams = [f"{s.lower()}@depth@100ms" for s in SYMBOLS]
    trade_url = f"wss://fstream.binance.com/market/stream?streams={'/'.join(trade_streams)}"
    depth_url = f"wss://fstream.binance.com/public/stream?streams={'/'.join(depth_streams)}"

    with lock:
        collector_state["status"] = "connecting"
        collector_state["started_at"] = now_ms()

    def update_status():
        t_ok = collector_state["trade_stream_connected"]
        d_ok = collector_state["depth_stream_connected"]
        collector_state["connected"] = d_ok
        collector_state["status"] = "connected" if (t_ok and d_ok) else ("partial" if (t_ok or d_ok) else "connecting")

    def run_multiplexed_stream(role, url):
        is_depth = (role == "depth")
        err_key = "depth_stream_error" if is_depth else "trade_stream_error"
        conn_key = "depth_stream_connected" if is_depth else "trade_stream_connected"
        reconnect_delay = 5
        while True:
            started_at = time.time()
            opened = False

            def on_open(ws):
                nonlocal opened, reconnect_delay
                opened = True
                reconnect_delay = 5
                with lock:
                    collector_state[conn_key] = True
                    collector_state[err_key] = None
                    collector_state["error"] = None
                    update_status()

            try:
                ws = websocket.WebSocketApp(url, on_open=on_open, on_message=handle_message)
                ws.run_forever(ping_interval=0, ping_timeout=None)
            except Exception as exc:
                with lock:
                    collector_state[err_key] = str(exc)
            finally:
                with lock:
                    collector_state[conn_key] = False
                    if is_depth and opened:
                        for sym in SYMBOLS:
                            st = orderbook[sym]
                            st["initialized"] = False
                            st["resyncing"] = False
                            st["last_update_id"] = None
                            st["bids"].clear()
                            st["asks"].clear()
                            st["liquidity_lots"]["bid"].clear()
                            st["liquidity_lots"]["ask"].clear()
                            st["buffer"].clear()
                    update_status()
            if time.time() - started_at >= 60:
                reconnect_delay = 5
            time.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, 60)

    def run_spot_stream():
        s_url = f"wss://data-stream.binance.vision/stream?streams={'/'.join(f'{s.lower()}@aggTrade' for s in SYMBOLS)}"

        def on_spot_msg(ws, msg):
            try:
                d = json.loads(msg).get("data", {})
                sym = str(d.get("s", "")).upper()
                if sym in SYMBOLS and d.get("e") in ("trade", "aggTrade"):
                    px, qty, tt = float(d.get("p", 0)), float(d.get("q", 0)), int(d.get("T", 0))
                    if px > 0 and qty > 0:
                        with lock:
                            _update_5m_cvd(spot_flow, sym, tt, -qty if d.get("m") else qty, px)
            except Exception:
                pass

        while True:
            try:
                websocket.WebSocketApp(s_url, on_message=on_spot_msg).run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                pass
            time.sleep(5)

    threading.Thread(target=run_spot_stream, name="binance-spot", daemon=True).start()
    t1 = threading.Thread(target=run_multiplexed_stream, args=("trade", trade_url), name="binance-trades", daemon=True)
    t2 = threading.Thread(target=run_multiplexed_stream, args=("depth", depth_url), name="binance-depths", daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()


def ensure_collector_started():
    global collector_thread
    if collector_thread is not None and collector_thread.is_alive():
        return
    with collector_start_lock:
        if collector_thread is not None and collector_thread.is_alive():
            return
        ensure_turso_worker_started()
        collector_thread = threading.Thread(target=collector_loop, name="binance-trade-collector", daemon=True)
        collector_thread.start()


@app.before_request
def before_request():
    ensure_collector_started()
    
# ============================================================
# ROUTES & UI (CLEAN V6 — ZERO PAPER BOT, ZERO BLOAT)
# ============================================================

@app.route("/")
def home():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>SA Institutional Footprint & Pulling-Delta Engine V6.0</title>
<style>
    * { box-sizing: border-box; margin: 0; padding: 0; user-select: none; -webkit-user-select: none; }
    html, body {
        position: fixed;
        inset: 0;
        width: 100%;
        height: 100%;
        background: #090b10;
        color: #d1d4dc;
        font-family: monospace;
        overflow: hidden;
        display: flex;
        flex-direction: column;
        touch-action: none;
    }
    @media (max-width: 768px) {
        .decision-bar { padding: 2px 6px !important; gap: 3px !important; }
        .bench-box, .smt-box { font-size: 9.5px !important; padding: 2px 5px !important; }
        .verdict-box { flex: 1 1 100% !important; padding: 2px 6px !important; font-size: 9.5px !important; line-height: 1.2 !important; }
        #masterVerdictTitle { font-size: 10px !important; }
        #masterVerdictReasons { font-size: 9px !important; }
    }
    .topbar {
        min-height: 38px;
        background: #11151f;
        border-bottom: 1px solid #232838;
        display: flex;
        align-items: center;
        padding: 2px 8px;
        gap: 6px;
        font-size: 11px;
        overflow-x: auto;
        white-space: nowrap;
        scrollbar-width: thin;
        scrollbar-color: #2962ff #11151f;
        flex-shrink: 0;
    }
    .topbar::-webkit-scrollbar { height: 4px; }
    .topbar::-webkit-scrollbar-thumb { background: #2962ff; border-radius: 2px; }
    .decision-bar {
        min-height: 34px;
        background: #0d111a;
        border-bottom: 1px solid #232838;
        display: flex;
        align-items: stretch;
        flex-wrap: wrap;
        padding: 4px 8px;
        gap: 6px;
        font-size: 11px;
        flex-shrink: 0;
    }
    .bench-box {
        background: #151a28;
        border: 1px solid #2a324b;
        padding: 3px 7px;
        border-radius: 3px;
        display: flex;
        flex-wrap: wrap;
        gap: 6px;
        align-items: center;
    }
    .smt-box {
        background: #181d2c;
        border: 1px solid #37474f;
        padding: 3px 8px;
        border-radius: 3px;
        font-weight: bold;
        font-size: 10.5px;
        display: flex;
        align-items: center;
        white-space: nowrap;
        color: #90a4ae;
    }
    .verdict-box {
        flex: 1 1 360px;
        min-width: 260px;
        padding: 4px 10px;
        border-radius: 4px;
        font-size: 10.5px;
        display: flex;
        flex-direction: column;
        align-items: flex-start;
        justify-content: center;
        gap: 2px;
        border: 1px solid #2c3347;
        background: #141926;
        white-space: normal;
        word-break: break-word;
        line-height: 1.35;
    }
    .brand { color: #00e676; font-weight: bold; margin-right: 4px; font-size: 12px; flex-shrink: 0; }
    select, .btn {
        background: #1a2030;
        color: #d1d4dc;
        border: 1px solid #2c3347;
        padding: 3px 6px;
        border-radius: 3px;
        font-family: monospace;
        font-size: 11px;
        cursor: pointer;
        flex-shrink: 0;
    }
    .btn.active { background: #2962ff; color: #fff; border-color: #2962ff; font-weight: bold; }
    .sep { width: 1px; height: 20px; background: #232838; margin: 0 2px; flex-shrink: 0; }
    .legend { display: flex; gap: 4px; font-size: 10px; align-items: center; margin-left: 2px; flex-shrink: 0; }
    .lg { padding: 1px 4px; border-radius: 2px; font-weight: bold; }
    .status-right { margin-left: auto; display: flex; gap: 8px; align-items: center; flex-shrink: 0; }
    .live-px { font-size: 13px; font-weight: bold; padding: 2px 6px; background: #1a2030; border-radius: 3px; }
    #wrap { flex: 1 1 auto; min-height: 0; width: 100%; position: relative; overflow: hidden; background: #090b10; touch-action: none; }
    canvas { display: block; touch-action: none; }
    .dom-slide-tab {
        position: absolute;
        top: 50%;
        transform: translateY(-50%);
        z-index: 30;
        background: rgba(41, 98, 255, 0.95);
        color: #ffffff;
        border: 1px solid #00e5ff;
        border-right: none;
        padding: 14px 6px;
        border-radius: 6px 0 0 6px;
        cursor: pointer;
        font-weight: bold;
        font-size: 11px;
        writing-mode: vertical-rl;
        text-orientation: mixed;
        letter-spacing: 1px;
        box-shadow: -3px 0 12px rgba(0,0,0,0.7);
        transition: right 0.15s ease, background 0.15s ease;
    }
    .dom-slide-tab:hover { background: #00e5ff; color: #000; }
    #ruleModal, #aiModal {
        display: none;
        position: fixed;
        inset: 36px 4%;
        background: rgba(11, 14, 22, 0.98);
        border: 1px solid #00e5ff;
        border-radius: 6px;
        z-index: 999;
        padding: 14px 18px;
        overflow-y: auto;
        color: #d1d4dc;
        font-size: 12px;
        line-height: 1.55;
        box-shadow: 0 12px 40px #000;
        touch-action: pan-y;
    }
    .rule-sec {
        background: #131824;
        border: 1px solid #232a3d;
        border-radius: 4px;
        padding: 10px 12px;
        margin-bottom: 10px;
    }
    .rule-sec h4 { color: #ffeb3b; margin-bottom: 6px; font-size: 13px; border-bottom: 1px solid #232a3d; padding-bottom: 4px; }
    .ai-input {
        width: 100%;
        background: #131824;
        color: #fff;
        border: 1px solid #2962ff;
        border-radius: 4px;
        padding: 8px 10px;
        font-family: monospace;
        font-size: 12px;
        margin-top: 6px;
    }
    .ai-reply-box {
        background: #0f1420;
        border: 1px solid #263147;
        border-radius: 4px;
        padding: 12px;
        margin-top: 10px;
        white-space: pre-wrap;
        font-size: 12px;
        line-height: 1.6;
        color: #e0f7fa;
        max-height: 52vh;
        overflow-y: auto;
    }
</style>
</head>
<body>

<div class="topbar">
    <span class="brand">⚡ SA V6.0</span>
    <select id="symSel" onchange="setSym(this.value)">
        <option value="BTCUSDT" selected>BTCUSDT</option>
        <option value="ETHUSDT">ETHUSDT</option>
        <option value="SOLUSDT">SOLUSDT</option>
        <option value="XRPUSDT">XRPUSDT</option>
    </select>
    <div class="sep"></div>
    <div id="tfBtns" style="display:flex;gap:3px;">
        <button class="btn active" onclick="setTF('1m',this)">1m</button>
        <button class="btn" onclick="setTF('3m',this)">3m</button>
        <button class="btn" onclick="setTF('5m',this)">5m</button>
        <button class="btn" onclick="setTF('15m',this)">15m</button>
        <button class="btn" onclick="setTF('30m',this)">30m</button>
        <button class="btn" onclick="setTF('1h',this)">1h</button>
        <button class="btn" onclick="setTF('4h',this)">4h</button>
        <button class="btn" onclick="setTF('1d',this)">1d</button>
    </div>
    <div class="sep"></div>
    <select id="tickMultSel" onchange="setTickMult(this.value)">
        <option value="auto" selected>Scale: Auto</option>
        <option value="1">1x (Raw)</option>
        <option value="2">2x</option>
        <option value="5">5x</option>
        <option value="10">10x</option>
        <option value="25">25x</option>
        <option value="50">50x</option>
    </select>
    <button class="btn" onclick="scaleY(0.82)">Y+</button>
    <button class="btn" onclick="scaleY(1.22)">Y-</button>
    <button class="btn" onclick="scaleX(1.18)">X+</button>
    <button class="btn" onclick="scaleX(0.84)">X-</button>
    <button class="btn" onclick="resetCamera()">Fit</button>
    <div class="sep"></div>
    <button class="btn" id="drawHBtn" onclick="setDrawTool('hline')" title="Horizontal Line">─</button>
    <button class="btn" id="drawTBtn" onclick="setDrawTool('trend')" title="Diagonal Line">╱</button>
    <button class="btn" id="drawBBtn" onclick="setDrawTool('box')" title="Box / FVG">▭</button>
    <button class="btn" id="drawEBtn" onclick="setDrawTool('erase')" title="Click Drawing to Delete">⌫</button>
    <button class="btn" onclick="undoDrawing()" title="Delete Last 1-by-1">↩</button>
    <button class="btn" onclick="clearAllDrawings()" title="Delete All Drawings" style="color:#ff5252;">🗑️</button>
    <button class="btn active" id="viewModeBtn" onclick="toggleViewMode()">👁️ PRO</button>
    <button class="btn" id="domToggleBtn" onclick="toggleDOM()">DOM</button>
    <button class="btn" onclick="toggleMeter()" style="background:#7c4dff;color:#fff;border-color:#b388ff;font-weight:bold;">📊 METER</button>
    <button class="btn" onclick="toggleAI()" style="background:#00bfa5;color:#000;border-color:#00e5ff;font-weight:bold;">🤖 AI MENTOR</button>
    <button class="btn" onclick="toggleRules()" style="border-color:#ffeb3b;color:#ffeb3b;font-weight:bold;">📖 RULES</button>

    <div class="legend">
        <span class="lg" style="background:#00e5ff;color:#000;">🧊B-HELD/ICE</span>
        <span class="lg" style="background:#ff9100;color:#000;">🧊A-CAP/ICE</span>
        <span class="lg" style="background:#ff4081;color:#fff;">🎭10s WALL P&Delta;</span>
        <span class="lg" style="background:#00e676;color:#000;">⚡ms&Delta; FLOW</span>
        <span class="lg" style="background:#ffeb3b;color:#000;">🟡 nPOC</span>
        <span class="lg" style="background:#e040fb;color:#fff;">🎯 UB-HI/LO</span>
    </div>

    <div class="status-right">
        <span id="connTxt" style="color:#00e676;">● SYNC</span>
        <span id="pxBox" class="live-px">--</span>
    </div>
</div>

<div class="decision-bar">
    <div class="bench-box">
        <span style="color:#8b93a7;">FLOW:</span>
        <span id="bmAvg" style="color:#d1d4dc;">Avg:--</span>
        <span style="color:#444;">|</span>
        <span id="bmHeavy" style="color:#ffeb3b;font-weight:bold;">HeavyL:>--</span>
        <span style="color:#444;">|</span>
        <span id="bmLvl" style="color:#00e5ff;font-weight:bold;">RestBook:--</span>
        <span style="color:#444;">|</span>
        <span id="bmCur" style="color:#fff;">Cur:--</span>
    </div>
    <div class="smt-box" id="smtRadarBox">🔗 SMT: SCANNING...</div>
    <div class="verdict-box" id="masterVerdictBox">
        <span id="masterVerdictTitle" style="font-weight:bold;font-size:11px;">SCANNING 4-PILLAR + SPOT/PERP ORDERFLOW...</span>
        <span id="masterVerdictReasons" style="font-size:10px;font-weight:normal;color:#cfd8dc;"></span>
    </div>
</div>

<div id="wrap">
    <canvas id="cv"></canvas>
    <div id="domSlideTab" class="dom-slide-tab" onclick="toggleDOM()">❮ BATTLE DOM</div>
</div>

<div id="aiModal">
    <div style="display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #00e5ff; padding-bottom:8px; margin-bottom:10px; position:sticky; top:0; background:#0b0e16; z-index:2;">
        <b style="color:#00e5ff; font-size:14px;">🤖 SA V6 AI MENTOR (Pure Gemini + ForexFactory IST + Spot/Perp + Liq)</b>
        <button class="btn" onclick="toggleAI()" style="background:#ff1744;color:#fff;border:none;padding:4px 12px;font-weight:bold;">✕ CLOSE</button>
    </div>
    <div style="font-size:11px; color:#b0bec5; margin-bottom:8px;">
        Quick Button daba kar 4-Pillar + News audit le, ya niche apna koi bhi sawal likh (chart, news, upcoming events) — seedha Hinglish jawab milega:
    </div>
    <div style="display:flex; gap:6px; flex-wrap:wrap; margin-bottom:6px;">
        <button class="btn" style="background:#1e88e5;color:#fff;border:none;padding:5px 10px;" onclick="askAI('Abhi live SA Engine data ke hisab se Scalp aur Intraday dono ka exact trade decision bata: Buying Ready hai, Selling Ready hai, ya Wait karna hai aur kyu?')">🔍 Verify Live Setup (Scalp + Intraday)</button>
        <button class="btn" style="background:#00897b;color:#fff;border:none;padding:5px 10px;" onclick="askAI('Main LONG trade dekh raha hu. Check karke bata ki humara DOM, Bid Absorption, Spot vs Perp, 10s Pulling Delta aur UB/nPOC magnets Long ko support kar rahe hain ya koi trap hai?')">🟢 Check LONG Alignment</button>
        <button class="btn" style="background:#e53935;color:#fff;border:none;padding:5px 10px;" onclick="askAI('Main SHORT trade dekh raha hu. Check karke bata ki humara DOM, Ask Absorption, Spot vs Perp, 10s Pulling Delta aur UB/nPOC magnets Short ko support kar rahe hain ya koi trap hai?')">🔴 Check SHORT Alignment</button>
    </div>
    <div style="display:flex; gap:6px;">
        <input type="text" id="aiUserPrompt" class="ai-input" placeholder="Yahan likh: koi bhi chart sawal ya live news/event..." onkeydown="if(event.key==='Enter') askAI()">
        <button class="btn" onclick="askAI()" style="background:#00e676;color:#000;font-weight:bold;padding:6px 16px;margin-top:6px;">🚀 ASK AI</button>
    </div>
    <div class="ai-reply-box" id="aiReplyBox">🤖 Ready! Upar koi button daba ya apna sawal likh kar ASK AI par click kar.</div>
</div>

<div id="ruleModal">
    <div style="display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #00e5ff; padding-bottom:8px; margin-bottom:12px; position:sticky; top:0; background:#0b0e16; z-index:2;">
        <b style="color:#00e5ff; font-size:14px;">⚡ SA V6 UNIFIED ORDERFLOW ENGINE — MASTER RULEBOOK</b>
        <button class="btn" onclick="toggleRules()" style="background:#ff1744;color:#fff;border:none;padding:4px 12px;font-weight:bold;">✕ CLOSE</button>
    </div>
    <div class="rule-sec" style="border-color:#00e676;">
        <h4 style="color:#00e676;">1. STRICT COLOR CODE (ZERO CONFUSION)</h4>
        • <b style="color:#00e676;">🟢 GREEN:</b> ONLY for <b>CONFIRMED REAL UPTREND / REAL BULL REVERSAL</b>.<br>
        • <b style="color:#ff1744;">🔴 RED:</b> ONLY for <b>CONFIRMED REAL DOWNTREND / REAL BEAR REVERSAL</b>.<br>
        • <b style="color:#ffab00;">🟡 AMBER:</b> For <b>FAKE PUMP (BULL TRAP)</b>, <b>FAKE DUMP (SHORT TRAP)</b>, and <b>BALANCE / WAIT</b>.<br>
        • <b style="color:#00e5ff;">🔵 CYAN / 🟠 ORANGE:</b> Active Trend Pullback (Hold Trend until Origin/Value breaks).
    </div>
    <div class="rule-sec" style="border-color:#00e5ff;">
        <h4 style="color:#00e5ff;">2. SPOT vs PERP CVD + LIVE LIQUIDATIONS + ICEBERGS</h4>
        • <b>Spot vs Perp Divergence:</b> Perp pump kare par Spot CVD negative ho = <b>⚠️ FAKE PUMP / BULL TRAP</b>.<br>
        • <b>Live Iceberg (🧊) &amp; Pre-Close Absorption (⏳ABS):</b> Candle close se pehle hi real-time wall reload aur absorption pakadta hai.<br>
        • <b>Liquidations (💥L/S):</b> 3-minute rolling Long/Short liquidation flush real reversal confirm karta hai.
    </div>
</div>

<div id="meterModal" style="display:none; position:fixed; inset:36px 4%; background:rgba(11,14,22,0.98); border:1px solid #b388ff; border-radius:6px; z-index:999; padding:14px 18px; overflow-y:auto; color:#d1d4dc; font-size:12px; line-height:1.55; box-shadow:0 12px 40px #000; touch-action:pan-y;">
    <div style="display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #b388ff; padding-bottom:8px; margin-bottom:12px; position:sticky; top:0; background:#0b0e16; z-index:2;">
        <b style="color:#b388ff; font-size:14px;">📊 LIVE PARAMETER CONFLUENCE METER</b>
        <button class="btn" onclick="toggleMeter()" style="background:#ff1744;color:#fff;border:none;padding:4px 12px;font-weight:bold;">✕ CLOSE</button>
    </div>
    <div id="meterModalBody" style="display:grid; grid-template-columns:repeat(auto-fit, minmax(300px, 1fr)); gap:12px;">
        Loading live parameters...
    </div>
</div>

<script>
const wrap = document.getElementById('wrap');
const cv = document.getElementById('cv');
const ctx = cv.getContext('2d', { alpha: false });
const slideTab = document.getElementById('domSlideTab');
const ruleModal = document.getElementById('ruleModal');
const aiModal = document.getElementById('aiModal');
const meterModal = document.getElementById('meterModal');
let latestEngineSummary = {};

function toggleRules() { ruleModal.style.display = (ruleModal.style.display === 'block') ? 'none' : 'block'; }
function toggleAI() { aiModal.style.display = (aiModal.style.display === 'block') ? 'none' : 'block'; }
function toggleMeter() { meterModal.style.display = (meterModal.style.display === 'block') ? 'none' : 'block'; needsRender = true; }

async function askAI(customPrompt) {
    const inp = document.getElementById('aiUserPrompt');
    const q = customPrompt || inp.value.trim();
    if (!q) return;
    const box = document.getElementById('aiReplyBox');
    box.innerText = '🧠 AI Mentor analyzing live V6 Orderflow, Spot/Perp, Liquidations & ForexFactory News...';
    try {
        const res = await fetch('/api/ai-mentor', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ symbol, timeframe: tf, question: q, engine_data: latestEngineSummary })
        });
        const data = await res.json();
        box.innerText = data.status === 'ok' ? data.reply : ('⚠️ AI Error: ' + (data.message || 'Check GEMINI_API_KEY.'));
    } catch (e) {
        box.innerText = '⚠️ Network error connecting to AI Mentor: ' + e.message;
    }
}

const STEP_MAP = { BTCUSDT: 1.0, ETHUSDT: 0.1, SOLUSDT: 0.01, XRPUSDT: 0.0001 };

let symbol = document.getElementById('symSel').value || 'BTCUSDT';
let tf = '1m';
let tickMultMode = document.getElementById('tickMultSel').value || 'auto';
let proViewMode = true;
let candles = [];
let peerCandles = [];
let smtState = { bias: 0, text: 'SYNCED' };
let obData = { bids: [], asks: [] };
let rawStep = STEP_MAP[symbol] || 1.0;

let isMobile = window.innerWidth < 768;
let showDOM = false;
let candleW = isMobile ? 185 : 265;
let panX = 0, minP = null, maxP = null, domScrollRows = 0;
let dragMode = null, lastX = 0, lastY = 0, curX = -1, curY = -1, pinchDist = null;
let needsRender = true;

let TIME_H = window.innerWidth < 768 ? 34 : 26;
const PILL_SAFE_H = 78;

function toggleViewMode() {
    proViewMode = !proViewMode;
    const btn = document.getElementById('viewModeBtn');
    btn.innerText = proViewMode ? '👁️ PRO' : '👁️ CLEAN';
    btn.classList.toggle('active', proViewMode);
    needsRender = true;
}

function getDomWidth() {
    if (!showDOM) return 0;
    return cv.width < 768 ? cv.width : Math.min(440, Math.max(360, Math.floor(cv.width * 0.35)));
}

function updateSlideTabUI() {
    const domW = getDomWidth();
    const btn = document.getElementById('domToggleBtn');
    if (showDOM) {
        slideTab.style.right = (cv.width < 768 ? Math.max(0, cv.width - 28) : domW) + 'px';
        slideTab.innerText = '❯ HIDE DOM';
        btn.innerText = 'DOM: ON';
        btn.classList.add('active');
    } else {
        slideTab.style.right = '0px';
        slideTab.innerText = '❮ BATTLE DOM';
        btn.innerText = 'DOM: OFF';
        btn.classList.remove('active');
    }
}

function getLayout() {
    isMobile = cv.width < 768;
    TIME_H = isMobile ? 34 : 26;
    const domW = getDomWidth();
    const yAxisW = (isMobile && showDOM) ? 0 : (isMobile ? 54 : 70);
    const chartW = (isMobile && showDOM) ? 0 : Math.max(80, cv.width - domW - yAxisW);
    const chartH = cv.height - TIME_H - PILL_SAFE_H;
    return { yAxisW, domW, chartW, chartH };
}

function resize() {
    const vH = window.visualViewport ? window.visualViewport.height : window.innerHeight;
    const vW = window.visualViewport ? window.visualViewport.width : window.innerWidth;
    document.body.style.height = Math.floor(vH) + 'px';
    const wrapTop = wrap.getBoundingClientRect().top;
    cv.width = Math.floor(vW);
    cv.height = Math.max(180, Math.floor(vH - wrapTop));
    updateSlideTabUI();
    needsRender = true;
}
window.addEventListener('resize', resize);
if (window.visualViewport) {
    window.visualViewport.addEventListener('resize', resize);
    window.visualViewport.addEventListener('scroll', resize);
}
setTimeout(resize, 150);
setTimeout(resize, 500);
resize();

function toggleDOM() { showDOM = !showDOM; updateSlideTabUI(); needsRender = true; }

let dayLevels = { cdh: null, cdl: null, pdh: null, pdl: null };
let htfFlow = { bias: 'NEU', score: 0, htf1: { tf: '15m', dir: 'NEU', poc: null }, htf2: { tf: '1h', dir: 'NEU', poc: null }, label: 'HTF:SYNCING' };
let oiState = { active: false, oi: 0, baseOi: 0, candleStartTs: 0, oiDelta: 0, oiPct: 0, updatedAt: 0 };

function setSym(s) {
    symbol = s;
    rawStep = STEP_MAP[s] || 1.0;
    candles = []; peerCandles = [];
    obData = { bids: [], asks: [], dom_raw: [] };
    dayLevels = { cdh: null, cdl: null, pdh: null, pdl: null };
    htfFlow = { bias: 'NEU', score: 0, htf1: { tf: '15m', dir: 'NEU', poc: null }, htf2: { tf: '1h', dir: 'NEU', poc: null }, label: 'HTF:SYNCING' };
    oiState = { active: false, oi: 0, baseOi: 0, candleStartTs: 0, oiDelta: 0, oiPct: 0, updatedAt: 0 };
    fpGlobalCache.clear();
    resetCamera();
    fetchClientOI();
    fetchData(true);
    fetchSmtPeer();
}
function setTF(t, b) {
    tf = t;
    document.querySelectorAll('#tfBtns .btn').forEach(el => el.classList.remove('active'));
    b.classList.add('active');
    candles = []; peerCandles = [];
    fpGlobalCache.clear();
    resetCamera();
    fetchData(true);
    fetchSmtPeer();
}
function setTickMult(v) { tickMultMode = v; needsRender = true; }
function scaleY(factor) {
    if (minP !== null && maxP !== null) {
        const mid = (maxP + minP) * 0.5;
        const half = Math.max((maxP - minP) * 0.5 * factor, rawStep * 2);
        minP = mid - half; maxP = mid + half; needsRender = true;
    }
}
function scaleX(factor) { candleW = Math.max(40, Math.min(540, candleW * factor)); needsRender = true; }
function resetCamera() { panX = 0; minP = null; maxP = null; domScrollRows = 0; candleW = window.innerWidth < 768 ? 185 : 265; needsRender = true; }

function detectZone(x, y) {
    const { chartW, yAxisW } = getLayout();
    if (x < chartW) return y >= cv.height - TIME_H - 6 ? 'xaxis' : 'chart';
    return x <= chartW + yAxisW ? 'yaxis' : 'dom';
}

function applyDrag(dx, dy) {
    const { chartH } = getLayout();
    if (dragMode === 'chart') {
        panX += dx;
        if (minP !== null && maxP !== null) {
            const shift = (dy / chartH) * (maxP - minP);
            minP += shift; maxP += shift;
        }
    } else if (dragMode === 'xaxis') {
        candleW = Math.max(40, Math.min(540, candleW * (1 - dx * 0.006)));
    } else if (dragMode === 'yaxis') {
        if (minP !== null && maxP !== null) {
            const mid = (maxP + minP) * 0.5;
            let half = (maxP - minP) * 0.5 * (1 + dy * 0.006);
            if (half >= rawStep * 2) { minP = mid - half; maxP = mid + half; }
        }
    } else if (dragMode === 'dom') {
        domScrollRows += (dy / 16);
    }
    needsRender = true;
}

const TF_MS_MAP = { '1m': 60000, '3m': 180000, '5m': 300000, '15m': 900000, '30m': 1800000, '1h': 3600000, '4h': 14400000, '1d': 86400000 };
let activeDrawTool = null, draftDraw = null, userDrawings = {};
try { userDrawings = JSON.parse(localStorage.getItem('sa_drawings_v1') || '{}') || {}; } catch (e) { userDrawings = {}; }
function saveUserDrawings() { try { localStorage.setItem('sa_drawings_v1', JSON.stringify(userDrawings)); } catch (e) {} }
function updateDrawBtnsUI() {
    const map = { hline: 'drawHBtn', trend: 'drawTBtn', box: 'drawBBtn', erase: 'drawEBtn' };
    Object.entries(map).forEach(([k, id]) => { const el = document.getElementById(id); if (el) el.classList.toggle('active', activeDrawTool === k); });
}
function setDrawTool(tool) { activeDrawTool = (activeDrawTool === tool) ? null : tool; draftDraw = null; updateDrawBtnsUI(); needsRender = true; }
function undoDrawing() { const list = userDrawings[symbol]; if (list && list.length > 0) { list.pop(); saveUserDrawings(); needsRender = true; } }
function clearAllDrawings() {
    if (userDrawings[symbol] && userDrawings[symbol].length > 0) { userDrawings[symbol] = []; saveUserDrawings(); }
    draftDraw = null; activeDrawTool = null; updateDrawBtnsUI(); needsRender = true;
}

function xToTime(x, rightStart) {
    if (!candles || candles.length === 0) return Date.now();
    const tfMs = TF_MS_MAP[tf] || 60000, lastIdx = candles.length - 1;
    const fIdx = lastIdx - (rightStart - x) / candleW;
    if (fIdx <= 0) return candles[0].start + fIdx * tfMs;
    if (fIdx >= lastIdx) return candles[lastIdx].start + (fIdx - lastIdx) * tfMs;
    const lo = Math.floor(fIdx);
    return candles[lo].start + (fIdx - lo) * (candles[lo + 1].start - candles[lo].start);
}
function timeToX(t, rightStart) {
    if (!candles || candles.length === 0) return 0;
    const tfMs = TF_MS_MAP[tf] || 60000, lastIdx = candles.length - 1;
    if (t <= candles[0].start) return rightStart - (lastIdx - (t - candles[0].start) / tfMs) * candleW;
    if (t >= candles[lastIdx].start) return rightStart - (lastIdx - (lastIdx + (t - candles[lastIdx].start) / tfMs)) * candleW;
    for (let i = 0; i < lastIdx; i++) {
        if (t >= candles[i].start && t <= candles[i + 1].start) {
            const span = Math.max(1, candles[i + 1].start - candles[i].start);
            return rightStart - (lastIdx - (i + (t - candles[i].start) / span)) * candleW;
        }
    }
    return rightStart;
}
function getChartPoint(x, y) {
    if (minP === null || maxP === null || !candles || candles.length === 0) return null;
    const { chartW, chartH } = getLayout(), pSpan = Math.max(maxP - minP, rawStep);
    const price = minP + ((chartH - y) / chartH) * pSpan;
    const rightStart = chartW - candleW * 0.62 + panX;
    return { price, time: xToTime(x, rightStart), rightStart, chartW, chartH, pSpan };
}
function ptToSegDist(px, py, x1, y1, x2, y2) {
    const dx = x2 - x1, dy = y2 - y1, lenSq = dx * dx + dy * dy;
    if (lenSq < 1e-6) return Math.hypot(px - x1, py - y1);
    const t = Math.max(0, Math.min(1, ((px - x1) * dx + (py - y1) * dy) / lenSq));
    return Math.hypot(px - (x1 + t * dx), py - (y1 + t * dy));
}
function deleteDrawingAt(x, y) {
    const list = userDrawings[symbol], cp = getChartPoint(x, y);
    if (!list || list.length === 0 || !cp) return false;
    const pToYLocal = p => cp.chartH - ((p - minP) / cp.pSpan) * cp.chartH;
    for (let i = list.length - 1; i >= 0; i--) {
        const d = list[i];
        if (d.type === 'hline' && Math.abs(y - pToYLocal(d.p1)) <= 10) { list.splice(i, 1); saveUserDrawings(); needsRender = true; return true; }
        if (d.type === 'trend' && ptToSegDist(x, y, timeToX(d.t1, cp.rightStart), pToYLocal(d.p1), timeToX(d.t2, cp.rightStart), pToYLocal(d.p2)) <= 10) { list.splice(i, 1); saveUserDrawings(); needsRender = true; return true; }
        if (d.type === 'box') {
            const x1 = timeToX(d.t1, cp.rightStart), y1 = pToYLocal(d.p1), x2 = timeToX(d.t2, cp.rightStart), y2 = pToYLocal(d.p2);
            if (x >= Math.min(x1, x2) - 8 && x <= Math.max(x1, x2) + 8 && y >= Math.min(y1, y2) - 8 && y <= Math.max(y1, y2) + 8) { list.splice(i, 1); saveUserDrawings(); needsRender = true; return true; }
        }
    }
    return false;
}
function handleDrawDown(x, y) {
    if (!activeDrawTool) return false;
    if (activeDrawTool === 'erase') { deleteDrawingAt(x, y); return true; }
    const cp = getChartPoint(x, y);
    if (!cp) return false;
    if (!userDrawings[symbol]) userDrawings[symbol] = [];
    if (activeDrawTool === 'hline') {
        userDrawings[symbol].push({ type: 'hline', p1: cp.price });
        saveUserDrawings(); activeDrawTool = null; updateDrawBtnsUI(); needsRender = true; return true;
    }
    if (draftDraw) {
        draftDraw.t2 = cp.time; draftDraw.p2 = cp.price;
        userDrawings[symbol].push({ type: draftDraw.type, t1: draftDraw.t1, p1: draftDraw.p1, t2: draftDraw.t2, p2: draftDraw.p2 });
        saveUserDrawings(); draftDraw = null; activeDrawTool = null; updateDrawBtnsUI(); needsRender = true; return true;
    }
    draftDraw = { type: activeDrawTool, t1: cp.time, p1: cp.price, t2: cp.time, p2: cp.price, startX: x, startY: y, moved: false };
    needsRender = true; return true;
}
function handleDrawMove(x, y) {
    if (!draftDraw) return false;
    const cp = getChartPoint(x, y);
    if (!cp) return false;
    draftDraw.t2 = cp.time; draftDraw.p2 = cp.price;
    if (Math.hypot(x - draftDraw.startX, y - draftDraw.startY) > 12) draftDraw.moved = true;
    needsRender = true; return true;
}
function handleDrawUp() {
    if (!draftDraw || !draftDraw.moved) return false;
    if (!userDrawings[symbol]) userDrawings[symbol] = [];
    userDrawings[symbol].push({ type: draftDraw.type, t1: draftDraw.t1, p1: draftDraw.p1, t2: draftDraw.t2, p2: draftDraw.p2 });
    saveUserDrawings(); draftDraw = null; activeDrawTool = null; updateDrawBtnsUI(); needsRender = true; return true;
}
function drawUserDrawings(rightStart, chartW, chartH, pToY, dec) {
    const list = (userDrawings[symbol] || []).slice();
    if (draftDraw) list.push(draftDraw);
    if (list.length === 0) return;
    ctx.save(); ctx.beginPath(); ctx.rect(0, 0, chartW, chartH); ctx.clip();
    list.forEach(d => {
        if (d.type === 'hline') {
            const py = pToY(d.p1);
            if (py < -5 || py > chartH + 5) return;
            ctx.strokeStyle = '#00e5ff'; ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.moveTo(0, py); ctx.lineTo(chartW, py); ctx.stroke();
            const lbl = d.p1.toFixed(dec); ctx.font = 'bold 9px monospace';
            const tw = ctx.measureText(lbl).width + 8;
            ctx.fillStyle = '#00e5ff'; ctx.fillRect(chartW - tw - 2, py - 7, tw, 14);
            ctx.fillStyle = '#000'; ctx.textAlign = 'right'; ctx.textBaseline = 'middle'; ctx.fillText(lbl, chartW - 6, py);
        } else if (d.type === 'trend') {
            const x1 = timeToX(d.t1, rightStart), y1 = pToY(d.p1), x2 = timeToX(d.t2, rightStart), y2 = pToY(d.p2);
            ctx.strokeStyle = '#ffd740'; ctx.lineWidth = 1.8;
            ctx.beginPath(); ctx.moveTo(x1, y1); ctx.lineTo(x2, y2); ctx.stroke();
            ctx.fillStyle = '#ffd740'; ctx.beginPath(); ctx.arc(x1, y1, 3, 0, Math.PI * 2); ctx.arc(x2, y2, 3, 0, Math.PI * 2); ctx.fill();
        } else if (d.type === 'box') {
            const x1 = timeToX(d.t1, rightStart), y1 = pToY(d.p1), x2 = timeToX(d.t2, rightStart), y2 = pToY(d.p2);
            const bx = Math.min(x1, x2), by = Math.min(y1, y2), bw = Math.abs(x2 - x1), bh = Math.abs(y2 - y1);
            ctx.fillStyle = 'rgba(0, 229, 255, 0.12)'; ctx.fillRect(bx, by, bw, bh);
            ctx.strokeStyle = '#00e5ff'; ctx.lineWidth = 1.2; ctx.strokeRect(bx, by, bw, bh);
            ctx.save(); ctx.setLineDash([4, 4]); ctx.strokeStyle = 'rgba(255, 235, 59, 0.65)';
            ctx.beginPath(); ctx.moveTo(bx, by + bh * 0.5); ctx.lineTo(bx + bw, by + bh * 0.5); ctx.stroke(); ctx.restore();
        }
    });
    ctx.restore();
}

window.addEventListener('keydown', e => { if (e.key === 'Escape' && (activeDrawTool || draftDraw)) { activeDrawTool = null; draftDraw = null; updateDrawBtnsUI(); needsRender = true; } });
cv.addEventListener('mousedown', e => {
    const r = cv.getBoundingClientRect(); lastX = e.clientX - r.left; lastY = e.clientY - r.top;
    const z = detectZone(lastX, lastY);
    if (z === 'chart' && activeDrawTool) { handleDrawDown(lastX, lastY); return; }
    dragMode = z;
});
window.addEventListener('mousemove', e => {
    const r = cv.getBoundingClientRect(); curX = e.clientX - r.left; curY = e.clientY - r.top;
    const z = detectZone(curX, curY);
    cv.style.cursor = activeDrawTool && z === 'chart' ? (activeDrawTool === 'erase' ? 'not-allowed' : 'cell') : ((z === 'xaxis') ? 'ew-resize' : ((z === 'yaxis' || z === 'dom') ? 'ns-resize' : 'crosshair'));
    if (draftDraw) handleDrawMove(curX, curY);
    else if (dragMode) { applyDrag(curX - lastX, curY - lastY); lastX = curX; lastY = curY; }
    else needsRender = true;
});
window.addEventListener('mouseup', () => { if (draftDraw) handleDrawUp(); dragMode = null; });
cv.addEventListener('dblclick', e => {
    if (activeDrawTool) return;
    const r = cv.getBoundingClientRect();
    if (detectZone(e.clientX - r.left, e.clientY - r.top) === 'dom') { domScrollRows = 0; needsRender = true; }
    else resetCamera();
});
cv.addEventListener('wheel', e => {
    e.preventDefault();
    const { chartH } = getLayout(), zone = detectZone(curX, curY), zoomIn = e.deltaY < 0;
    if (zone === 'dom') domScrollRows += (e.deltaY > 0 ? -2 : 2);
    else if (zone === 'yaxis') scaleY(zoomIn ? 0.84 : 1.19);
    else if (zone === 'xaxis') scaleX(zoomIn ? 1.15 : 0.87);
    else {
        candleW = Math.max(40, Math.min(540, candleW * (zoomIn ? 1.15 : 0.87)));
        if (!e.shiftKey && minP !== null && maxP !== null) {
            const span = maxP - minP, newSpan = Math.max(rawStep * 6, span * (zoomIn ? 0.85 : 1.18));
            const mouseRatio = Math.max(0.1, Math.min(0.9, (chartH - curY) / chartH));
            const mousePrice = minP + span * mouseRatio;
            minP = mousePrice - newSpan * mouseRatio; maxP = minP + newSpan;
        }
    }
    needsRender = true;
}, { passive: false });
cv.addEventListener('touchstart', e => {
    e.preventDefault();
    const r = cv.getBoundingClientRect();
    if (e.touches.length === 1) {
        lastX = e.touches[0].clientX - r.left; lastY = e.touches[0].clientY - r.top; curX = lastX; curY = lastY;
        const z = detectZone(lastX, lastY);
        if (z === 'chart' && activeDrawTool) { handleDrawDown(lastX, lastY); dragMode = null; pinchDist = null; return; }
        dragMode = z; pinchDist = null;
    } else if (e.touches.length === 2) {
        dragMode = null; pinchDist = Math.hypot(e.touches[0].clientX - e.touches[1].clientX, e.touches[0].clientY - e.touches[1].clientY);
    }
}, { passive: false });
cv.addEventListener('touchmove', e => {
    e.preventDefault();
    const r = cv.getBoundingClientRect();
    if (e.touches.length === 1 && draftDraw) {
        const tx = e.touches[0].clientX - r.left, ty = e.touches[0].clientY - r.top;
        handleDrawMove(tx, ty); lastX = tx; lastY = ty; curX = tx; curY = ty;
    } else if (e.touches.length === 1 && dragMode) {
        const tx = e.touches[0].clientX - r.left, ty = e.touches[0].clientY - r.top;
        applyDrag(tx - lastX, ty - lastY); lastX = tx; lastY = ty; curX = tx; curY = ty;
    } else if (e.touches.length === 2 && pinchDist !== null) {
        const newDist = Math.hypot(e.touches[0].clientX - e.touches[1].clientX, e.touches[0].clientY - e.touches[1].clientY);
        if (newDist > 10) { const ratio = newDist / pinchDist; candleW = Math.max(40, Math.min(540, candleW * ratio)); scaleY(1 / ratio); pinchDist = newDist; needsRender = true; }
    }
}, { passive: false });
cv.addEventListener('touchend', () => { if (draftDraw) handleDrawUp(); dragMode = null; pinchDist = null; });

async function fetchClientOI() {
    if (document.hidden) return;
    const reqSym = symbol;
    try {
        const res = await fetch(`/api/oi?symbol=${reqSym}`);
        if (!res.ok) return;
        const d = await res.json();
        if (reqSym !== symbol || !d || d.openInterest === undefined) return;
        const curOi = parseFloat(d.openInterest) || 0;
        if (curOi <= 0) return;

        const curCandleStart = candles.length > 0 ? candles[candles.length - 1].start : 0;
        const storeKey = `sa_oi_ring_${reqSym}`;
        if (!Array.isArray(oiState.history)) oiState.history = [];

        if (!oiState.active || oiState.baseOi <= 0 || oiState.history.length === 0) {
            let saved = null;
            try { saved = JSON.parse(sessionStorage.getItem(storeKey) || 'null'); } catch (e) {}
            if (saved && Array.isArray(saved.history) && saved.history.length > 0 && (Date.now() - saved.ts < 1800000)) {
                oiState.history = saved.history.slice(-10);
                oiState.baseOi = saved.baseOi || oiState.history[0];
                oiState.candleStartTs = saved.candleStartTs || curCandleStart;
            } else {
                oiState.baseOi = curOi; oiState.candleStartTs = curCandleStart;
            }
        } else if (curCandleStart > 0 && oiState.candleStartTs > 0 && curCandleStart !== oiState.candleStartTs) {
            oiState.baseOi = (oiState.baseOi * 0.45) + (oiState.oi * 0.55);
            oiState.candleStartTs = curCandleStart;
        }

        const lastSample = oiState.history.length > 0 ? oiState.history[oiState.history.length - 1] : 0;
        if (Math.abs(curOi - lastSample) > 1e-6 || oiState.history.length < 4) {
            oiState.history.push(curOi);
            if (oiState.history.length > 10) oiState.history.shift();
        }

        let upSteps = 0, downSteps = 0;
        for (let i = 1; i < oiState.history.length; i++) {
            const diff = oiState.history[i] - oiState.history[i - 1];
            if (diff > 0) upSteps++; else if (diff < 0) downSteps++;
        }
        const totSteps = upSteps + downSteps;
        const winDelta = curOi - (oiState.history[0] || curOi);
        const baseDelta = curOi - oiState.baseOi;
        const realOiDelta = (winDelta * 0.60) + (baseDelta * 0.40);
        let consistency = 'FLAT';
        if (totSteps >= 2) {
            if (upSteps > downSteps && winDelta > 0 && baseDelta >= 0) consistency = (upSteps / totSteps >= 0.65) ? 'CONSISTENT_UP' : 'MILD_UP';
            else if (downSteps > upSteps && winDelta < 0 && baseDelta <= 0) consistency = (downSteps / totSteps >= 0.65) ? 'CONSISTENT_DOWN' : 'MILD_DOWN';
            else consistency = 'CHOPPY';
        } else if (Math.abs(realOiDelta) > 0) consistency = realOiDelta > 0 ? 'MILD_UP' : 'MILD_DOWN';

        oiState.oi = curOi; oiState.oiDelta = realOiDelta; oiState.consistency = consistency;
        oiState.active = true; oiState.updatedAt = Date.now();
        try { sessionStorage.setItem(storeKey, JSON.stringify({ baseOi: oiState.baseOi, candleStartTs: oiState.candleStartTs, history: oiState.history, ts: Date.now() })); } catch (e) {}
        needsRender = true;
    } catch (e) {
        if (Date.now() - oiState.updatedAt > 30000) oiState.active = false;
    }
}
setInterval(() => { if (!document.hidden) fetchClientOI(); }, 6000);
setTimeout(fetchClientOI, 600);

let fetching = false, fetchSeq = 0, dataVersion = 0;
async function fetchData(forceNow = false) {
    if (fetching && !forceNow) return;
    fetching = true;
    const mySeq = ++fetchSeq, reqSym = symbol, reqTf = tf;
    const oiQuery = oiState.active ? `&c_oi=${oiState.oi.toFixed(2)}&c_oid=${oiState.oiDelta.toFixed(2)}` : '';
    try {
        const [cRes, obRes] = await Promise.all([
            fetch(`/api/candles?symbol=${reqSym}&timeframe=${reqTf}&limit=30`),
            fetch(`/api/orderbook?symbol=${reqSym}&limit=80${oiQuery}`)
        ]);
        const cData = await cRes.json(), oData = await obRes.json();
        if (mySeq !== fetchSeq || reqSym !== symbol || reqTf !== tf) return;

        if (cData.status === 'ok' && cData.candles && cData.symbol === symbol) {
            candles = cData.candles;
            if (cData.day_levels) dayLevels = cData.day_levels;
            if (cData.htf_flow) htfFlow = cData.htf_flow;
            if (candles.length > 0) {
                const last = candles[candles.length - 1], pxEl = document.getElementById('pxBox');
                pxEl.innerText = last.close;
                pxEl.style.color = last.close >= last.open ? '#00e676' : '#ff5252';
            }
        }
        if (oData.status === 'ok' && oData.symbol === symbol) obData = oData;
        document.getElementById('connTxt').innerText = '● SYNC';
        document.getElementById('connTxt').style.color = '#00e676';
        dataVersion++; needsRender = true;
    } catch (e) {
        document.getElementById('connTxt').innerText = '● RETRY';
        document.getElementById('connTxt').style.color = '#ff9800';
    } finally { if (mySeq === fetchSeq) fetching = false; }
}

async function fetchSmtPeer() {
    const peerSym = (symbol === 'BTCUSDT') ? 'ETHUSDT' : 'BTCUSDT';
    try {
        const res = await fetch(`/api/candles?symbol=${peerSym}&timeframe=${tf}&limit=30`);
        const d = await res.json();
        if (d.status === 'ok' && d.candles) { peerCandles = d.candles; updateSmtRadar(peerSym); needsRender = true; }
    } catch (e) {}
}

function updateSmtRadar(peerSym) {
    const el = document.getElementById('smtRadarBox');
    if (!candles || candles.length < 10 || !peerCandles || peerCandles.length < 10) return;
    if (smtState.sym !== symbol || smtState.tf !== tf) {
        smtState = { bias: 0, text: 'SYNCED', sym: symbol, tf: tf, pivotPx: null, peerPivotPx: null, invalidPx: null, targetPx: null, age: 0 };
    }
    const peerMap = new Map(); peerCandles.forEach(p => peerMap.set(p.start, p));
    const aligned = []; candles.slice(-28).forEach(c => { const p = peerMap.get(c.start); if (p) aligned.push({ c, p }); });
    if (aligned.length < 10) return;

    const n = aligned.length, cLast = aligned[n - 1].c, pLast = aligned[n - 1].p;
    let swingLowIdx = -1, swingHighIdx = -1;
    for (let i = n - 4; i >= 2; i--) {
        if (swingLowIdx === -1) {
            const cLo = aligned[i].c.low, pLo = aligned[i].p.low;
            if ((cLo <= aligned[i-1].c.low && cLo <= aligned[i-2].c.low && cLo <= aligned[i+1].c.low && cLo <= aligned[i+2].c.low) ||
                (pLo <= aligned[i-1].p.low && pLo <= aligned[i-2].p.low && pLo <= aligned[i+1].p.low && pLo <= aligned[i+2].p.low)) swingLowIdx = i;
        }
        if (swingHighIdx === -1) {
            const cHi = aligned[i].c.high, pHi = aligned[i].p.high;
            if ((cHi >= aligned[i-1].c.high && cHi >= aligned[i-2].c.high && cHi >= aligned[i+1].c.high && cHi >= aligned[i+2].c.high) ||
                (pHi >= aligned[i-1].p.high && pHi >= aligned[i-2].p.high && pHi >= aligned[i+1].p.high && pHi >= aligned[i+2].p.high)) swingHighIdx = i;
        }
        if (swingLowIdx !== -1 && swingHighIdx !== -1) break;
    }

    const shortSym = symbol.replace('USDT', ''), shortPeer = peerSym.replace('USDT', '');
    const dec = rawStep < 0.01 ? 4 : (rawStep < 1 ? 2 : 1);

    if (smtState.bias === 1 && ((cLast.close < smtState.invalidPx && smtState.peerPivotPx !== null && pLast.low < smtState.peerPivotPx) || (smtState.targetPx !== null && cLast.high >= smtState.targetPx))) {
        smtState = { bias: 0, text: 'SYNCED', sym: symbol, tf: tf, pivotPx: null, peerPivotPx: null, invalidPx: null, targetPx: null, age: 0 };
    } else if (smtState.bias === -1 && ((cLast.close > smtState.invalidPx && smtState.peerPivotPx !== null && pLast.high > smtState.peerPivotPx) || (smtState.targetPx !== null && cLast.low <= smtState.targetPx))) {
        smtState = { bias: 0, text: 'SYNCED', sym: symbol, tf: tf, pivotPx: null, peerPivotPx: null, invalidPx: null, targetPx: null, age: 0 };
    }

    let freshBull = null, freshBear = null;
    if (swingLowIdx !== -1) {
        const refCLo = aligned[swingLowIdx].c.low, refPLo = aligned[swingLowIdx].p.low;
        let postCLo = Infinity, postPLo = Infinity, sweepAge = 99;
        for (let j = swingLowIdx + 1; j < n; j++) {
            if (aligned[j].c.low < postCLo) postCLo = aligned[j].c.low;
            if (aligned[j].p.low < postPLo) postPLo = aligned[j].p.low;
            if ((aligned[j].c.low < refCLo) !== (aligned[j].p.low < refPLo)) sweepAge = n - 1 - j;
        }
        if ((postCLo < refCLo) !== (postPLo < refPLo) && sweepAge <= 10 && cLast.close >= postCLo) {
            const stronger = !(postCLo < refCLo) ? shortSym : shortPeer;
            freshBull = { bias: 1, sym: symbol, tf: tf, pivotPx: refCLo, peerPivotPx: refPLo, invalidPx: Math.min(refCLo, postCLo), targetPx: swingHighIdx !== -1 ? aligned[swingHighIdx].c.high : null, age: sweepAge, text: `BULL SWING SMT (${stronger} Held ${refCLo.toFixed(dec)} | ${sweepAge}c)` };
        }
    }
    if (swingHighIdx !== -1) {
        const refCHi = aligned[swingHighIdx].c.high, refPHi = aligned[swingHighIdx].p.high;
        let postCHi = -Infinity, postPHi = -Infinity, sweepAge = 99;
        for (let j = swingHighIdx + 1; j < n; j++) {
            if (aligned[j].c.high > postCHi) postCHi = aligned[j].c.high;
            if (aligned[j].p.high > postPHi) postPHi = aligned[j].p.high;
            if ((aligned[j].c.high > refCHi) !== (aligned[j].p.high > refPHi)) sweepAge = n - 1 - j;
        }
        if ((postCHi > refCHi) !== (postPHi > refPHi) && sweepAge <= 10 && cLast.close <= postCHi) {
            const weaker = !(postCHi > refCHi) ? shortSym : shortPeer;
            freshBear = { bias: -1, sym: symbol, tf: tf, pivotPx: refCHi, peerPivotPx: refPHi, invalidPx: Math.max(refCHi, postCHi), targetPx: swingLowIdx !== -1 ? aligned[swingLowIdx].c.low : null, age: sweepAge, text: `BEAR SWING SMT (${weaker} Failed ${refCHi.toFixed(dec)} | ${sweepAge}c)` };
        }
    }
    if (freshBull && (!freshBear || freshBull.age <= freshBear.age)) smtState = freshBull;
    else if (freshBear) smtState = freshBear;

    if (smtState.bias === 1) { el.style.background = 'rgba(0,229,255,0.22)'; el.style.borderColor = '#00e5ff'; el.style.color = '#00e5ff'; el.innerText = `🚨 ${smtState.text}`; }
    else if (smtState.bias === -1) { el.style.background = 'rgba(255,145,0,0.22)'; el.style.borderColor = '#ff9100'; el.style.color = '#ffab00'; el.innerText = `🚨 ${smtState.text}`; }
    else { el.style.background = '#181d2c'; el.style.borderColor = '#37474f'; el.style.color = '#90a4ae'; el.innerText = `🔗 SWING SMT: ${shortSym}/${shortPeer} SYNCED`; }
}

function fmt(v) {
    if (!v) return '0';
    const a = Math.abs(v);
    if (a >= 1000) return (v / 1000).toFixed(1) + 'k';
    if (a >= 10) return v.toFixed(0);
    if (a >= 1) return v.toFixed(1);
    return v.toFixed(2);
}

const fpGlobalCache = new Map();
function groupFootprint(fpRaw, low, high, effStep, closePx, liveRestBench) {
    if (!fpRaw) return [];
    const arr = Array.isArray(fpRaw) ? fpRaw : Object.values(fpRaw);
    if (arr.length === 0) return [];
    const firstV = arr[0] ? (arr[0].volume || 0) : 0, lastV = arr[arr.length - 1] ? (arr[arr.length - 1].volume || 0) : 0;
    const cacheKey = `${symbol}_${tf}_${effStep.toFixed(6)}_${low}_${high}_${arr.length}_${firstV.toFixed(3)}_${lastV.toFixed(3)}`;
    const hit = fpGlobalCache.get(cacheKey);
    if (hit) return hit;
    if (fpGlobalCache.size > 400) fpGlobalCache.clear();
    const res = _computeGroupFootprint(arr, low, high, effStep, closePx, liveRestBench);
    fpGlobalCache.set(cacheKey, res);
    return res;
}

function _computeGroupFootprint(fpRaw, low, high, effStep, closePx, liveRestBench) {
    const map = new Map();
    fpRaw.forEach(l => {
        if (l.price < low - effStep * 2.5 || l.price > high + effStep * 2.5) return;
        const bucket = Math.floor(l.price / effStep + 1e-9) * effStep, key = bucket.toFixed(6);
        let g = map.get(key);
        if (!g) { g = { price: bucket, buy: 0, sell: 0, volume: 0, trades: 0, bid_pulled: 0, ask_pulled: 0, pulled_qty: 0 }; map.set(key, g); }
        g.buy += (l.buy || 0); g.sell += (l.sell || 0); g.volume += (l.volume || 0); g.trades += (l.trades || 0);
        let bp = l.bid_pulled || 0, ap = l.ask_pulled || 0;
        if (bp === 0 && ap === 0 && (l.pulled_qty || 0) > 0) { if (l.price <= closePx) bp = l.pulled_qty; else ap = l.pulled_qty; }
        g.bid_pulled += bp; g.ask_pulled += ap;
    });
    const restCap = Math.max((liveRestBench || 15) * 4.5, 45), out = [];
    map.forEach(g => {
        if (g.volume <= 0 && g.bid_pulled <= 0 && g.ask_pulled <= 0) return;
        const maxPull = Math.max(g.volume * 3.5, restCap);
        g.bid_pulled = Math.min(g.bid_pulled, maxPull); g.ask_pulled = Math.min(g.ask_pulled, maxPull);
        g.pulled_qty = g.bid_pulled + g.ask_pulled;
        out.push(g);
    });
    return out.sort((a, b) => a.price - b.price);
}

function getLiveRestingBenchmark(effStep, lastClose) {
    const bidsArr = obData.bids || [], asksArr = obData.asks || [];
    if (bidsArr.length === 0 && asksArr.length === 0) return 0;
    const bucketMap = new Map(), maxDist = effStep * 25;
    bidsArr.forEach(b => { if (Math.abs(b.price - lastClose) <= maxDist) { const k = 'B' + Math.floor(b.price / effStep + 1e-9); bucketMap.set(k, (bucketMap.get(k) || 0) + b.quantity); } });
    asksArr.forEach(a => { if (Math.abs(a.price - lastClose) <= maxDist) { const k = 'A' + Math.floor(a.price / effStep + 1e-9); bucketMap.set(k, (bucketMap.get(k) || 0) + a.quantity); } });
    const vals = Array.from(bucketMap.values()).filter(v => v > 0);
    return vals.length === 0 ? 0 : vals.reduce((a, b) => a + b, 0) / vals.length;
}

function updateFlowBenchmarks(avgFlowVol, heavyLvlBenchmark, liveRestBench) {
    if (!candles || candles.length < 2) return { totalCvd: 0 };
    const sample = candles.slice(-20), last = sample[sample.length - 1];
    const curRvol = (last.volume || 0) / avgFlowVol;
    document.getElementById('bmAvg').innerText = `Avg:${fmt(avgFlowVol)}`;
    document.getElementById('bmHeavy').innerText = `HeavyL:>${fmt(heavyLvlBenchmark)}`;
    document.getElementById('bmLvl').innerText = `RestBook:${fmt(liveRestBench)}`;
    document.getElementById('bmCur').innerText = `Cur:${fmt(last.volume)}(${curRvol.toFixed(1)}x)`;
    document.getElementById('bmCur').style.color = curRvol >= 1.3 ? '#00e676' : '#d1d4dc';
    const totalCvd = sample.reduce((s, c) => s + (c.delta || 0), 0);
    return { totalCvd };
}

function drawLoop() {
    if (needsRender) {
        needsRender = false;
        try { drawAll(); } catch (err) { console.error("Render error:", err); }
    }
    requestAnimationFrame(drawLoop);
}

function drawAll() {
    const W = cv.width;
    const H = cv.height;
    const { yAxisW, domW, chartW, chartH } = getLayout();
    rawStep = STEP_MAP[symbol] || 1.0;
    const dec = rawStep < 0.01 ? 4 : (rawStep < 1 ? 2 : 1);

    ctx.fillStyle = '#090b10';
    ctx.fillRect(0, 0, W, H);

    if (!candles || candles.length === 0) {
        ctx.fillStyle = '#6c738a';
        ctx.font = '12px monospace';
        ctx.fillText('Loading Orderflow...', Math.max(10, chartW / 2 - 70), chartH / 2);
        return;
    }

    let totalHistVol = 0, totalHistTrades = 0, histCount = 0;
    candles.forEach((hc, idx) => {
        if (idx < candles.length - 1 || candles.length === 1) {
            totalHistVol += (hc.volume || 0);
            totalHistTrades += (hc.trades || 1);
            histCount++;
        }
    });
    const avgFlowVol = Math.max(totalHistVol / Math.max(1, histCount), 0.001);
    const baselineLotSize = Math.max(totalHistVol / Math.max(1, totalHistTrades), 0.0001);

    const nakedPocs = [];
    const unfinishedLevels = [];
    for (let i = 0; i < candles.length - 1; i++) {
        const c = candles[i];
        if (c.poc != null) {
            let touched = false;
            for (let j = i + 1; j < candles.length; j++) {
                if (candles[j].low <= c.poc && candles[j].high >= c.poc) { touched = true; break; }
            }
            if (!touched) nakedPocs.push({ price: c.poc, startIdx: i, vol: c.poc_volume || 0 });
        }

        const fpArr = Array.isArray(c.footprint) ? c.footprint : Object.values(c.footprint || {});
        if (fpArr.length > 0) {
            let hiLvl = null, loLvl = null;
            fpArr.forEach(l => {
                if ((l.volume || 0) <= 0) return;
                if (!hiLvl || l.price > hiLvl.price) hiLvl = l;
                if (!loLvl || l.price < loLvl.price) loLvl = l;
            });
            const minUbSideVol = Math.max(baselineLotSize * 0.8, 0.05);
            if (hiLvl && (hiLvl.buy || 0) >= minUbSideVol && (hiLvl.sell || 0) >= minUbSideVol) {
                let sweptHi = false;
                for (let j = i + 1; j < candles.length; j++) {
                    if (candles[j].high > hiLvl.price + rawStep * 0.2) { sweptHi = true; break; }
                }
                if (!sweptHi) unfinishedLevels.push({ price: hiLvl.price, startIdx: i, type: 'UB-HIGH', buy: hiLvl.buy, sell: hiLvl.sell });
            }
            if (loLvl && (loLvl.buy || 0) >= minUbSideVol && (loLvl.sell || 0) >= minUbSideVol) {
                let sweptLo = false;
                for (let j = i + 1; j < candles.length; j++) {
                    if (candles[j].low < loLvl.price - rawStep * 0.2) { sweptLo = true; break; }
                }
                if (!sweptLo) unfinishedLevels.push({ price: loLvl.price, startIdx: i, type: 'UB-LOW', buy: loLvl.buy, sell: loLvl.sell });
            }
        }
    }

    const rightStart = chartW - candleW * 0.62 + panX;
    const vis = [];
    for (let i = candles.length - 1; i >= 0; i--) {
        const cx = rightStart - (candles.length - 1 - i) * candleW;
        if (cx + candleW < 0) break;
        if (cx - candleW <= chartW) vis.push({ c: candles[i], cx, idx: i });
    }
    if (vis.length === 0) return;

    if (minP === null || maxP === null) {
        let lo = Infinity, hi = -Infinity;
        vis.slice(0, Math.min(vis.length, isMobile ? 2 : 4)).forEach(({ c }) => {
            if (c.low < lo) lo = c.low;
            if (c.high > hi) hi = c.high;
        });
        const span = Math.max(hi - lo, rawStep * 10);
        minP = lo - span * 0.12;
        maxP = hi + span * 0.14;
    }

    const pSpan = Math.max(maxP - minP, rawStep);
    let mult = 1;
    if (tickMultMode === 'auto') {
        const maxRowsOnScreen = Math.max(10, Math.floor(chartH / 16));
        const rawRows = pSpan / rawStep;
        if (rawRows > maxRowsOnScreen) {
            const needed = rawRows / maxRowsOnScreen;
            mult = [1, 2, 5, 10, 20, 25, 50, 100, 200, 500].find(s => s >= needed) || Math.ceil(needed);
        }
    } else {
        mult = parseInt(tickMultMode, 10) || 1;
    }

    const lastC = candles[candles.length - 1];
    let calcMult = mult;
    if (tickMultMode === 'auto') {
        const ref4 = candles.slice(-4);
        const refSpan = Math.max((Math.max(...ref4.map(x => x.high)) - Math.min(...ref4.map(x => x.low))) * 1.26, rawStep * 10);
        const rawRowsRef = refSpan / rawStep;
        calcMult = rawRowsRef > 24 ? ([1, 2, 5, 10, 20, 25, 50, 100, 200, 500].find(s => s >= rawRowsRef / 24) || Math.ceil(rawRowsRef / 24)) : 1;
    }
    const calcStep = rawStep * calcMult;
    const effStep = rawStep * mult;
    const liveRestBench = getLiveRestingBenchmark(calcStep, lastC.close);

    let totalCalcBuckets = 0, totalCalcVol = 0;
    candles.slice(-12).forEach(c => {
        const gFp = groupFootprint(c.footprint, c.low, c.high, calcStep, c.close, liveRestBench).filter(x => x.volume > 0);
        totalCalcBuckets += Math.max(gFp.length, 1);
        totalCalcVol += (c.volume || 0);
    });
    const tfAvgCellVol = Math.max(totalCalcVol / Math.max(totalCalcBuckets, 1), (avgFlowVol / 12.0) * 0.85);
    const heavyLvlBenchmark = liveRestBench > 0
        ? Math.max(tfAvgCellVol * 1.50, Math.min(tfAvgCellVol * 2.2, liveRestBench * 1.25))
        : tfAvgCellVol * 1.65;

    const macroInfo = updateFlowBenchmarks(avgFlowVol, heavyLvlBenchmark, liveRestBench);

    const pToY = p => chartH - ((p - minP) / pSpan) * chartH;
    const yToP = y => minP + ((chartH - y) / chartH) * pSpan;
    const rowH = Math.max(3, Math.abs(pToY(minP + effStep) - pToY(minP)));

    ctx.strokeStyle = '#131722';
    ctx.lineWidth = 1;
    const gCount = isMobile ? 7 : 10;
    for (let i = 0; i <= gCount; i++) {
        const gy = (chartH / gCount) * i;
        ctx.beginPath(); ctx.moveTo(0, gy); ctx.lineTo(chartW, gy); ctx.stroke();
    }

    const candleIdxToX = idx => rightStart - (candles.length - 1 - idx) * candleW;

    nakedPocs.slice(-8).forEach(np => {
        if (np.price < minP || np.price > maxP) return;
        const py = pToY(np.price + effStep * 0.5);
        if (py < 14 || py > chartH - 14) return;
        const startX = Math.max(0, candleIdxToX(np.startIdx));
        ctx.save(); ctx.strokeStyle = 'rgba(255, 235, 59, 0.65)'; ctx.lineWidth = 1.2; ctx.setLineDash([5, 4]);
        ctx.beginPath(); ctx.moveTo(startX, py); ctx.lineTo(chartW, py); ctx.stroke(); ctx.restore();
        const lbl = `🟡 nPOC ${np.price.toFixed(dec)} (${fmt(np.vol)})`;
        ctx.font = 'bold 8.5px monospace';
        const tw = ctx.measureText(lbl).width + 8;
        ctx.fillStyle = 'rgba(255, 235, 59, 0.92)'; ctx.fillRect(chartW - tw - 4, py - 7, tw, 14);
        ctx.fillStyle = '#000'; ctx.textAlign = 'right'; ctx.textBaseline = 'middle'; ctx.fillText(lbl, chartW - 8, py);
    });

    unfinishedLevels.slice(-8).forEach(ub => {
        if (ub.price < minP || ub.price > maxP) return;
        const py = pToY(ub.price + effStep * 0.5);
        if (py < 14 || py > chartH - 14) return;
        const startX = Math.max(0, candleIdxToX(ub.startIdx));
        const isHi = ub.type === 'UB-HIGH';
        ctx.save(); ctx.strokeStyle = isHi ? '#e040fb' : '#00e5ff'; ctx.lineWidth = 1.5; ctx.setLineDash([2, 3]);
        ctx.beginPath(); ctx.moveTo(startX, py); ctx.lineTo(chartW, py); ctx.stroke(); ctx.restore();
        const lbl = `🎯 ${ub.type} ${ub.price.toFixed(dec)} (${fmt(ub.sell)}x${fmt(ub.buy)})`;
        ctx.font = 'bold 8.5px monospace';
        const tw = ctx.measureText(lbl).width + 8;
        ctx.fillStyle = isHi ? 'rgba(224, 64, 251, 0.92)' : 'rgba(0, 229, 255, 0.92)';
        ctx.fillRect(chartW - tw - 4, py - 7, tw, 14);
        ctx.fillStyle = '#000'; ctx.textAlign = 'right'; ctx.textBaseline = 'middle'; ctx.fillText(lbl, chartW - 8, py);
    });

    const timeBarTop = H - TIME_H;
    ctx.fillStyle = '#11151f'; ctx.fillRect(0, timeBarTop, chartW, TIME_H);
    ctx.strokeStyle = '#263147'; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(0, timeBarTop); ctx.lineTo(chartW, timeBarTop); ctx.stroke();

    let cvd = 0, hoveredCellInfo = null;

    vis.slice().reverse().forEach(({ c, cx, idx }) => {
        cvd += (c.delta || 0);
        const isUp = c.close >= c.open, col = isUp ? '#00e676' : '#ff5252';
        const yH = pToY(c.high), yL = pToY(c.low), yO = pToY(c.open), yC = pToY(c.close);
        const boxW = candleW * 0.94, boxL = cx - boxW / 2, boxR = cx + boxW / 2, spineX = cx;

        const fp = groupFootprint(c.footprint, c.low, c.high, effStep, c.close, liveRestBench);
        const tradedCells = fp.filter(x => x.volume > 0);
        let maxV = 1, sumV = 0, pocBucketPrice = c.poc, maxBucketV = -1;
        tradedCells.forEach(l => {
            if (l.volume > maxV) maxV = l.volume;
            if (l.volume > maxBucketV) { maxBucketV = l.volume; pocBucketPrice = l.price; }
            sumV += l.volume;
        });

        const avgV = Math.max(tradedCells.length > 0 ? sumV / tradedCells.length : tfAvgCellVol, tfAvgCellVol * 0.90);
        const effectiveHeavyAbsCut = Math.max(avgV * 1.75, heavyLvlBenchmark * 1.15);
        const effectiveDispCut = Math.max(avgV * 1.60, heavyLvlBenchmark * 1.05);
        const effectiveHeavyPullQty = Math.max((liveRestBench > 0 ? Math.max(liveRestBench, heavyLvlBenchmark) : heavyLvlBenchmark) * 1.05, avgV * 1.25);

        if (c.vah != null && c.val != null) {
            const yVah = pToY(c.vah + effStep * 0.5), yVal = pToY(c.val - effStep * 0.5);
            ctx.fillStyle = 'rgba(41, 182, 246, 0.05)'; ctx.fillRect(boxL, yVah, boxW, Math.max(2, yVal - yVah));
            ctx.strokeStyle = '#29b6f6'; ctx.lineWidth = 1;
            ctx.beginPath(); ctx.moveTo(boxL, yVah); ctx.lineTo(boxR, yVah); ctx.moveTo(boxL, yVal); ctx.lineTo(boxR, yVal); ctx.stroke();
        }

        const barX = boxL + 3;
        ctx.strokeStyle = col; ctx.lineWidth = 2;
        ctx.beginPath(); ctx.moveTo(barX, yH); ctx.lineTo(barX, yL); ctx.stroke();
        ctx.fillStyle = col; ctx.fillRect(barX - 3, Math.min(yO, yC), 6, Math.max(Math.abs(yC - yO), 2));
        ctx.strokeStyle = '#262c3d'; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(spineX, yH); ctx.lineTo(spineX, yL); ctx.stroke();

        const halfW = (boxW - 10) * 0.5, canPrint = candleW >= 65 && rowH >= 10;
        let topSummary = null, botSummary = null, cBidPullSum = 0, cAskPullSum = 0, dispBuyCount = 0, dispSellCount = 0;
        const cRange = Math.max(c.high - c.low, rawStep * 0.5), closePos = (c.close - c.low) / cRange;

        fp.forEach((l, rowIdx) => {
            const py = pToY(l.price + effStep * 0.5);
            const sellV = l.sell || 0, buyV = l.buy || 0, totV = l.volume || 0, bPull = l.bid_pulled || 0, aPull = l.ask_pulled || 0;
            cBidPullSum += bPull; cAskPullSum += aPull;
            if (totV <= 0 && bPull <= 0 && aPull <= 0) return;

            let clusSell = sellV, clusBuy = buyV;
            if (rowIdx > 0 && Math.abs(fp[rowIdx - 1].price - l.price) <= effStep * 1.5) { clusSell += (fp[rowIdx - 1].sell || 0); clusBuy += (fp[rowIdx - 1].buy || 0); }
            if (rowIdx + 1 < fp.length && Math.abs(fp[rowIdx + 1].price - l.price) <= effStep * 1.5) { clusSell += (fp[rowIdx + 1].sell || 0); clusBuy += (fp[rowIdx + 1].buy || 0); }
            const clusTot = clusSell + clusBuy;
            const clusBPct = clusTot > 0 ? Math.round((clusSell / clusTot) * 100) : 0;
            const clusAPct = clusTot > 0 ? Math.round((clusBuy / clusTot) * 100) : 0;
            const trd = Math.max(l.trades || 1, 1), lvlLotSize = totV / trd, lotRatio = lvlLotSize / baselineLotSize;
            const lvlPullDelta = bPull - aPull;
            const bPullPct = bPull > 0 ? Math.round((bPull / (bPull + sellV)) * 100) : 0;
            const aPullPct = aPull > 0 ? Math.round((aPull / (aPull + buyV)) * 100) : 0;
            const bAbsPct = totV > 0 ? Math.round((sellV / totV) * 100) : 0;
            const aAbsPct = totV > 0 ? Math.round((buyV / totV) * 100) : 0;

            const strictAbsCut = Math.max(effectiveHeavyAbsCut * 1.15, heavyLvlBenchmark * 1.25);
            const isStealthChurnLvl = clusTot >= Math.max(avgV * 3.2, heavyLvlBenchmark * 1.75) && clusBPct >= 43 && clusAPct >= 43;
            const inBidCluster = l.price <= (c.low + cRange * 0.36);
            const bidClusterShifted = c.close > l.price + effStep * 0.8 && (c.close >= c.open || closePos >= 0.52);
            let bidAbsType = null;
            if (inBidCluster && bidClusterShifted && ((sellV >= strictAbsCut && bAbsPct >= 62) || (clusSell >= strictAbsCut * 1.65 && clusBPct >= 62 && sellV >= heavyLvlBenchmark) || isStealthChurnLvl)) {
                bidAbsType = 'heavy';
                if (!botSummary || sellV > botSummary.val) botSummary = { type: 'ABS', val: sellV, pct: Math.max(bAbsPct, clusBPct) };
            }

            const inAskCluster = l.price >= (c.high - cRange * 0.36);
            const askClusterShifted = c.close < l.price - effStep * 0.8 && (c.close <= c.open || closePos <= 0.48);
            let askAbsType = null;
            if (inAskCluster && askClusterShifted && ((buyV >= strictAbsCut && aAbsPct >= 62) || (clusBuy >= strictAbsCut * 1.65 && clusAPct >= 62 && buyV >= heavyLvlBenchmark) || isStealthChurnLvl)) {
                askAbsType = 'heavy';
                if (!topSummary || buyV > topSummary.val) topSummary = { type: 'ABS', val: buyV, pct: Math.max(aAbsPct, clusAPct) };
            }

            const sellImb = sellV > buyV * 2.5 && sellV > 0, buyImb = buyV > sellV * 2.5 && buyV > 0;
            const isBullDispSweep = !askAbsType && buyImb && buyV >= effectiveDispCut && c.close > l.price + effStep * 0.3 && c.close > c.open;
            const isBearDispSweep = !bidAbsType && sellImb && sellV >= effectiveDispCut && c.close < l.price - effStep * 0.3 && c.close < c.open;
            if (isBullDispSweep) dispBuyCount++;
            if (isBearDispSweep) dispSellCount++;

            const bidPullType = (bPull >= effectiveHeavyPullQty && bPullPct >= 55) ? 'heavy' : null;
            const askPullType = (aPull >= effectiveHeavyPullQty && aPullPct >= 55) ? 'heavy' : null;
            if (py < -20 || py > chartH + 10) return;

            const cellH = Math.max(rowH - 1, 2), topY = py - cellH * 0.5;
            if (proViewMode) {
                if (bidAbsType === 'heavy') { ctx.fillStyle = 'rgba(0, 229, 255, 0.24)'; ctx.fillRect(spineX - halfW, topY, halfW, cellH); }
                else if (bidPullType === 'heavy' && lvlPullDelta > 0) { ctx.fillStyle = 'rgba(255, 64, 129, 0.22)'; ctx.fillRect(spineX - halfW, topY, halfW, cellH); }
                if (askAbsType === 'heavy') { ctx.fillStyle = 'rgba(255, 145, 0, 0.26)'; ctx.fillRect(spineX, topY, halfW, cellH); }
                else if (askPullType === 'heavy' && lvlPullDelta < 0) { ctx.fillStyle = 'rgba(224, 64, 251, 0.22)'; ctx.fillRect(spineX, topY, halfW, cellH); }
            }

            ctx.fillStyle = sellImb ? 'rgba(255, 23, 68, 0.55)' : 'rgba(242, 54, 69, 0.25)';
            ctx.fillRect(spineX - halfW * Math.min(1, sellV / maxV), topY, halfW * Math.min(1, sellV / maxV), cellH);
            ctx.fillStyle = buyImb ? 'rgba(0, 230, 118, 0.55)' : 'rgba(8, 153, 129, 0.25)';
            ctx.fillRect(spineX, topY, halfW * Math.min(1, buyV / maxV), cellH);

            const isPoc = pocBucketPrice != null && Math.abs(l.price - pocBucketPrice) < effStep * 0.4;
            if (isPoc) { ctx.strokeStyle = '#ffeb3b'; ctx.lineWidth = 1.5; ctx.strokeRect(spineX - halfW, topY, halfW * 2, cellH); }

            if (curX >= boxL && curX <= boxR && curY >= topY && curY <= topY + cellH) {
                let rowRole = '⚪ NORMAL FLOW';
                if (bidAbsType === 'heavy') rowRole = '🧊 PASSIVE BID ABSORPTION (BULLISH)';
                else if (askAbsType === 'heavy') rowRole = '🧊 PASSIVE ASK ABSORPTION (BEARISH)';
                else if (isBullDispSweep) rowRole = '⚡ BUY DISPLACEMENT SWEEP';
                else if (isBearDispSweep) rowRole = '⚡ SELL DISPLACEMENT SWEEP';
                hoveredCellInfo = { price: l.price, sellV, buyV, bPull, aPull, lvlPullDelta, bPullPct, aPullPct, bAbsPct, aAbsPct, trades: trd, lvlLotSize, lotRatio, rowRole };
                ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1; ctx.strokeRect(spineX - halfW, topY, halfW * 2, cellH);
            }

            if (canPrint) {
                ctx.textBaseline = 'middle';
                const leftMark = proViewMode ? (bidAbsType === 'heavy' ? '🛡️' : (isBearDispSweep ? '⚡' : '')) : '';
                const rightMark = proViewMode ? (askAbsType === 'heavy' ? '🛡️' : (isBullDispSweep ? '⚡' : '')) : '';
                ctx.font = (sellImb || isPoc || leftMark) ? 'bold 9.5px monospace' : '9.5px monospace';
                ctx.fillStyle = bidAbsType === 'heavy' ? '#00e5ff' : (isBearDispSweep ? '#ffd700' : (sellImb ? '#ff5252' : (isPoc ? '#ffeb3b' : '#e0e3eb')));
                ctx.textAlign = 'right'; ctx.fillText(`${leftMark}${fmt(sellV)}`, spineX - 4, py);

                ctx.font = (buyImb || isPoc || rightMark) ? 'bold 9.5px monospace' : '9.5px monospace';
                ctx.fillStyle = askAbsType === 'heavy' ? '#ff9100' : (isBullDispSweep ? '#ffd700' : (buyImb ? '#00e676' : (isPoc ? '#ffeb3b' : '#e0e3eb')));
                ctx.textAlign = 'left'; ctx.fillText(`${fmt(buyV)}${rightMark}`, spineX + 4, py);

                if (proViewMode && candleW >= 185) {
                    if (bidAbsType === 'heavy') { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = '#00e5ff'; ctx.textAlign = 'left'; ctx.fillText(`B-ABS:${bAbsPct}%`, boxL + 5, py); }
                    else if (bidPullType === 'heavy') { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = '#ff4081'; ctx.textAlign = 'left'; ctx.fillText(`BP:${fmt(bPull)}`, boxL + 5, py); }
                    if (askAbsType === 'heavy') { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = '#ff9100'; ctx.textAlign = 'right'; ctx.fillText(`A-ABS:${aAbsPct}%`, boxR - 3, py); }
                    else if (askPullType === 'heavy') { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = '#e040fb'; ctx.textAlign = 'right'; ctx.fillText(`AP:${fmt(aPull)}`, boxR - 3, py); }
                    else if (isPoc) { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = '#ffeb3b'; ctx.textAlign = 'right'; ctx.fillText('POC', boxR - 3, py); }
                }
            }
        });

        const cVol = c.volume || 0, rvol = cVol / avgFlowVol;
        const mktBuyPct = cVol > 0 ? Math.round(((c.buy_volume || 0) / cVol) * 100) : 50, mktSellPct = 100 - mktBuyPct;
        const candlePullDelta = cBidPullSum - cAskPullSum;
        const cBpPct = cBidPullSum > 0 ? Math.round((cBidPullSum / (cBidPullSum + (c.sell_volume || 1))) * 100) : 0;
        const cApPct = cAskPullSum > 0 ? Math.round((cAskPullSum / (cAskPullSum + (c.buy_volume || 1))) * 100) : 0;

        let botYBanner = yL + 16;
        if (proViewMode && candleW >= 70 && rvol >= 0.75) {
            ctx.font = 'bold 9px monospace'; ctx.textAlign = 'center';
            if (topSummary && c.close < c.high - rawStep) {
                const topYBanner = Math.max(16, yH - 18);
                ctx.fillStyle = 'rgba(255, 145, 0, 0.92)'; ctx.fillRect(cx - 66, topYBanner, 132, 13);
                ctx.fillStyle = '#000'; ctx.fillText(`▼ ASK CAPPED:${fmt(topSummary.val)}(${topSummary.pct}%)`, cx, topYBanner + 7);
            }
            if (botSummary && c.close > c.low + rawStep) {
                ctx.fillStyle = 'rgba(0, 229, 255, 0.92)'; ctx.fillRect(cx - 66, botYBanner, 132, 13);
                ctx.fillStyle = '#000'; ctx.fillText(`▲ BID HELD:${fmt(botSummary.val)}(${botSummary.pct}%)`, cx, botYBanner + 7);
                botYBanner += 18;
            }
        }

        if (candleW >= 65) {
            const pillW = Math.min(candleW * 0.96, 202), pillH = 44;
            const pillY = Math.min(Math.max(botYBanner + 5, yL + 18), H - TIME_H - pillH - 3), pillX = cx - pillW * 0.5;
            ctx.fillStyle = 'rgba(12, 16, 24, 0.90)'; ctx.fillRect(pillX, pillY, pillW, pillH);
            ctx.strokeStyle = 'rgba(60, 72, 98, 0.65)'; ctx.strokeRect(pillX, pillY, pillW, pillH);
            ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.font = 'bold 9px monospace';
            ctx.fillStyle = c.delta >= 0 ? '#00e676' : '#ff5252';
            ctx.fillText(`Δ${c.delta >= 0 ? '+' : ''}${fmt(c.delta)} | V:${fmt(c.volume)} (${rvol.toFixed(1)}x)`, cx, pillY + 9);
            ctx.font = '8.5px monospace'; ctx.fillStyle = '#b0b8c8';
            ctx.fillText(`CVD:${cvd >= 0 ? '+' : ''}${fmt(cvd)} | B:${mktBuyPct}% S:${mktSellPct}%`, cx, pillY + 22);
            ctx.font = 'bold 8.5px monospace'; ctx.fillStyle = candlePullDelta < 0 ? '#00e5ff' : (candlePullDelta > 0 ? '#ff4081' : '#90a4ae');
            ctx.fillText(`10sBP:${fmt(cBidPullSum)}(${cBpPct}%) AP:${fmt(cAskPullSum)}(${cApPct}%)`, cx, pillY + 35);
        }

        if (candleW >= 40) {
            ctx.fillStyle = '#cfd8dc'; ctx.font = 'bold 10px monospace'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
            ctx.fillText(new Date(c.start).toTimeString().slice(0, 5), cx, timeBarTop + 12);
        }
    });

    drawUserDrawings(rightStart, chartW, chartH, pToY, dec);

    const hudW = Math.min(chartW - 12, 520);
    ctx.fillStyle = 'rgba(17, 21, 31, 0.92)'; ctx.fillRect(6, 6, hudW, hoveredCellInfo ? 66 : 22);
    ctx.strokeStyle = '#2962ff'; ctx.strokeRect(6, 6, hudW, hoveredCellInfo ? 66 : 22);
    ctx.fillStyle = '#00e5ff'; ctx.font = 'bold 10px monospace'; ctx.textAlign = 'left';
    ctx.fillText(`Scale:${mult}x (${effStep.toFixed(dec)}) | HeavyL:>${fmt(heavyLvlBenchmark)} | RestBook:${fmt(liveRestBench)}`, 12, 17);
    if (hoveredCellInfo) {
        const h = hoveredCellInfo;
        ctx.fillStyle = '#ffeb3b'; ctx.fillText(`Px:${h.price.toFixed(dec)} | Sell(Bid):${fmt(h.sellV)}(${h.bAbsPct}%) | Buy(Ask):${fmt(h.buyV)}(${h.aAbsPct}%)`, 12, 33);
        ctx.fillStyle = '#ff80ab'; ctx.fillText(`10sBP:${fmt(h.bPull)}(${h.bPullPct}%) | 10sAP:${fmt(h.aPull)}(${h.aPullPct}%) | PΔ:${h.lvlPullDelta>=0?'+':''}${fmt(h.lvlPullDelta)}`, 12, 47);
        ctx.fillStyle = '#00e5ff'; ctx.fillText(`Trades:${h.trades} | AvgLot:${fmt(h.lvlLotSize)}(${h.lotRatio.toFixed(1)}x) | ${h.rowRole}`, 12, 61);
    }

    const yAxisX = chartW;
    ctx.fillStyle = '#11151f'; ctx.fillRect(yAxisX, 0, yAxisW, H);
    ctx.fillStyle = '#8b93a7'; ctx.font = '10px monospace'; ctx.textAlign = 'left';
    for (let i = 0; i <= gCount; i++) { const gy = (chartH / gCount) * i; ctx.fillText(yToP(gy).toFixed(dec), yAxisX + 4, gy); }
    const curPy = pToY(lastC.close);
    if (curPy >= 0 && curPy <= chartH) {
        ctx.fillStyle = lastC.close >= lastC.open ? '#00c853' : '#ff1744'; ctx.fillRect(yAxisX, curPy - 10, yAxisW, 20);
        ctx.fillStyle = '#fff'; ctx.font = 'bold 10px monospace'; ctx.fillText(lastC.close.toFixed(dec), yAxisX + 4, curPy);
    }

    // =========================================================================
    // V6 BATTLE DOM + PRE-CLOSE ABSORPTION + SPOT/PERP & LIQ DECISION ENGINE
    // =========================================================================
    try {
        const domStep = Math.max(calcStep || rawStep || 1.0, 1e-6);
        const bidsArr = Array.isArray(obData.bids) ? obData.bids : [];
        const asksArr = Array.isArray(obData.asks) ? obData.asks : [];
        const rawDomArr = Array.isArray(obData.dom_raw) ? obData.dom_raw : [];
        const liveCenterP = Math.floor(lastC.close / domStep + 1e-9) * domStep;
        const prevClosedC = candles.length >= 2 ? candles[candles.length - 2] : lastC;

        const bidMap = new Map(), askMap = new Map(), rawDomCluster = new Map(), domMagnetMap = new Map();
        bidsArr.forEach(b => { if (b && Number.isFinite(b.price)) { const k = (Math.floor(b.price / domStep + 1e-9) * domStep).toFixed(6); bidMap.set(k, (bidMap.get(k) || 0) + (Number(b.quantity) || 0)); } });
        asksArr.forEach(a => { if (a && Number.isFinite(a.price)) { const k = (Math.floor(a.price / domStep + 1e-9) * domStep).toFixed(6); askMap.set(k, (askMap.get(k) || 0) + (Number(a.quantity) || 0)); } });
        rawDomArr.forEach(d => {
            if (!d || !Number.isFinite(d.price)) return;
            const k = (Math.floor(d.price / domStep + 1e-9) * domStep).toFixed(6);
            let cur = rawDomCluster.get(k) || { msBidAdd: 0, msAskAdd: 0, flashBp: 0, flashAp: 0, agedBp: 0, agedAp: 0, agedBidExec: 0, agedAskExec: 0, iceBid: 0, iceAsk: 0 };
            cur.msBidAdd += (Number(d.ms_bid_add) || 0); cur.msAskAdd += (Number(d.ms_ask_add) || 0);
            cur.flashBp += (Number(d.flash_bid_pull) || 0); cur.flashAp += (Number(d.flash_ask_pull) || 0);
            cur.agedBp += (Number(d.aged_bid_pull) || 0); cur.agedAp += (Number(d.aged_ask_pull) || 0);
            cur.agedBidExec += (Number(d.aged_bid_exec) || 0); cur.agedAskExec += (Number(d.aged_ask_exec) || 0);
            cur.iceBid += (Number(d.iceberg_bid) || 0); cur.iceAsk += (Number(d.iceberg_ask) || 0);
            rawDomCluster.set(k, cur);
        });
        nakedPocs.forEach(np => domMagnetMap.set((Math.floor(np.price / domStep + 1e-9) * domStep).toFixed(6), { type: 'nPOC', lbl: '🟡nPOC' }));
        unfinishedLevels.forEach(ub => domMagnetMap.set((Math.floor(ub.price / domStep + 1e-9) * domStep).toFixed(6), { type: ub.type, lbl: ub.type === 'UB-HIGH' ? '🎯UB-HI' : '🎯UB-LO' }));

        if (window._smtSyncVer !== dataVersion && peerCandles.length >= 10) {
            window._smtSyncVer = dataVersion;
            updateSmtRadar((symbol === 'BTCUSDT') ? 'ETHUSDT' : 'BTCUSDT');
        }

        const structSet = candles.slice(-6), stickyMap = new Map();
        let minActivePrice = lastC.low, maxActivePrice = lastC.high, dispBullLevels = 0, dispBearLevels = 0;
        const effCellBench = Math.max(tfAvgCellVol, (avgFlowVol / 10.0) * 0.95);
        const strictWallBench = Math.max(effCellBench * 1.65, heavyLvlBenchmark * 1.05);

        const isBidWallIntact = (wallPx, formedIdx) => { for (let m = formedIdx + 1; m < candles.length - 1; m++) { if (candles[m].close < wallPx - domStep * 0.25) return false; } return lastC.close >= wallPx - domStep * 0.40; };
        const isAskWallIntact = (wallPx, formedIdx) => { for (let m = formedIdx + 1; m < candles.length - 1; m++) { if (candles[m].close > wallPx + domStep * 0.25) return false; } return lastC.close <= wallPx + domStep * 0.40; };

        const activeBidWalls = [], activeAskWalls = [], reclaimedBidWalls = [], reclaimedAskWalls = [], brokenBidWalls = [], brokenAskWalls = [], domWallStatusMap = new Map();

        structSet.forEach((rc, sIdx) => {
            const globalCandleIdx = candles.length - structSet.length + sIdx;
            const isRecent3 = sIdx >= Math.max(0, structSet.length - 3);
            if (isRecent3) { if (rc.low < minActivePrice) minActivePrice = rc.low; if (rc.high > maxActivePrice) maxActivePrice = rc.high; }
            const rcRange = Math.max(rc.high - rc.low, rawStep * 0.5), rcClosePos = (rc.close - rc.low) / rcRange;
            const gList = groupFootprint(rc.footprint, rc.low, rc.high, domStep, rc.close, liveRestBench);

            for (let i = 0; i < gList.length; i++) {
                const gl = gList[i], k = gl.price.toFixed(6);
                if (isRecent3) {
                    const wt = (sIdx === structSet.length - 1) ? 1.0 : ((sIdx === structSet.length - 2) ? 0.85 : 0.55);
                    let cur = stickyMap.get(k) || { buy: 0, sell: 0, bp: 0, ap: 0 };
                    cur.buy += gl.buy * wt; cur.sell += gl.sell * wt; cur.bp += gl.bid_pulled * wt; cur.ap += gl.ask_pulled * wt;
                    stickyMap.set(k, cur);
                }
                let clusSell = gl.sell || 0, clusBuy = gl.buy || 0;
                if (i > 0 && Math.abs(gList[i - 1].price - gl.price) <= domStep * 1.5) { clusSell += (gList[i - 1].sell || 0); clusBuy += (gList[i - 1].buy || 0); }
                if (i + 1 < gList.length && Math.abs(gList[i + 1].price - gl.price) <= domStep * 1.5) { clusSell += (gList[i + 1].sell || 0); clusBuy += (gList[i + 1].buy || 0); }
                const clusTot = clusSell + clusBuy, clusBPct = clusTot > 0 ? (clusSell / clusTot) * 100 : 0, clusAPct = clusTot > 0 ? (clusBuy / clusTot) * 100 : 0;
                const isHeavyChurn = clusTot >= strictWallBench * 1.65 && clusBPct >= 43 && clusAPct >= 43;
                const bRestHere = bidMap.get(k) || 0, aRestHere = askMap.get(k) || 0, rawD = rawDomCluster.get(k);

                const hitBid = gl.price <= (rc.low + rcRange * 0.40) && rc.close > gl.price + domStep * 0.30 && (rc.close >= rc.open || rcClosePos >= 0.48) && (
                    (clusSell >= strictWallBench && clusBPct >= 60 && gl.sell >= effCellBench * 0.95) || isHeavyChurn
                    || (gl.sell >= effCellBench * 1.30 && bRestHere >= Math.max(liveRestBench * 1.50, effCellBench * 1.20))
                    || (rawD && rawD.iceBid >= effCellBench * 0.90)
                );
                const hitAsk = gl.price >= (rc.high - rcRange * 0.40) && rc.close < gl.price - domStep * 0.30 && (rc.close <= rc.open || rcClosePos <= 0.52) && (
                    (clusBuy >= strictWallBench && clusAPct >= 60 && gl.buy >= effCellBench * 0.95) || isHeavyChurn
                    || (gl.buy >= effCellBench * 1.30 && aRestHere >= Math.max(liveRestBench * 1.50, effCellBench * 1.20))
                    || (rawD && rawD.iceAsk >= effCellBench * 0.90)
                );
                const age = structSet.length - 1 - sIdx;
                if (hitBid) {
                    const intact = isBidWallIntact(gl.price, globalCandleIdx);
                    const wObj = { price: gl.price, vol: Math.round(clusSell), pct: Math.round(clusBPct), x: Number((clusSell / Math.max(effCellBench, 0.001)).toFixed(1)), age };
                    let brokeBefore = false;
                    for (let m = globalCandleIdx + 1; m < candles.length - 1; m++) { if (candles[m].close < gl.price - domStep * 0.25) brokeBefore = true; }
                    if (intact && !brokeBefore) { activeBidWalls.push(wObj); domWallStatusMap.set(k, { state: 'BID_INTACT', ...wObj }); }
                    else if (brokeBefore && lastC.close > gl.price + domStep * 0.30) { reclaimedBidWalls.push(wObj); activeBidWalls.push(wObj); domWallStatusMap.set(k, { state: 'BID_RECLAIMED', ...wObj }); }
                    else { brokenBidWalls.push(wObj); if (!domWallStatusMap.has(k)) domWallStatusMap.set(k, { state: 'BID_BROKEN', ...wObj }); }
                }
                if (hitAsk) {
                    const intact = isAskWallIntact(gl.price, globalCandleIdx);
                    const wObj = { price: gl.price, vol: Math.round(clusBuy), pct: Math.round(clusAPct), x: Number((clusBuy / Math.max(effCellBench, 0.001)).toFixed(1)), age };
                    let brokeBefore = false;
                    for (let m = globalCandleIdx + 1; m < candles.length - 1; m++) { if (candles[m].close > gl.price + domStep * 0.25) brokeBefore = true; }
                    if (intact && !brokeBefore) { activeAskWalls.push(wObj); domWallStatusMap.set(k, { state: 'ASK_INTACT', ...wObj }); }
                    else if (brokeBefore && lastC.close < gl.price - domStep * 0.30) { reclaimedAskWalls.push(wObj); activeAskWalls.push(wObj); domWallStatusMap.set(k, { state: 'ASK_RECLAIMED', ...wObj }); }
                    else { brokenAskWalls.push(wObj); if (!domWallStatusMap.has(k)) domWallStatusMap.set(k, { state: 'ASK_BROKEN', ...wObj }); }
                }
                if (sIdx >= Math.max(0, structSet.length - 2)) {
                    const stHere = domWallStatusMap.get(k)?.state || '';
                    if (stHere !== 'ASK_INTACT' && gl.buy > gl.sell * 2.5 && gl.buy >= effCellBench * 1.45 && rc.close > gl.price + domStep * 0.3 && lastC.close >= gl.price) dispBullLevels++;
                    if (stHere !== 'BID_INTACT' && gl.sell > gl.buy * 2.5 && gl.sell >= effCellBench * 1.45 && rc.close < gl.price - domStep * 0.3 && lastC.close <= gl.price) dispBearLevels++;
                }
            }
        });

        const minVisibleBucket = Math.max(Math.floor((minActivePrice - domStep * 5) / domStep) * domStep, liveCenterP - domStep * 80);
        const maxVisibleBucket = Math.min(Math.ceil((maxActivePrice + domStep * 5) / domStep) * domStep, liveCenterP + domStep * 80);
        const activeDomRows = [];

        for (let p = maxVisibleBucket; p >= minVisibleBucket; p -= domStep) {
            const k = p.toFixed(6), bRest = bidMap.get(k) || 0, aRest = askMap.get(k) || 0;
            const st = stickyMap.get(k) || { buy: 0, sell: 0, bp: 0, ap: 0 };
            const rawD = rawDomCluster.get(k) || { msBidAdd: 0, msAskAdd: 0, flashBp: 0, flashAp: 0, agedBp: 0, agedAp: 0, agedBidExec: 0, agedAskExec: 0, iceBid: 0, iceAsk: 0 };
            const mag = domMagnetMap.get(k) || null, wStat = domWallStatusMap.get(k) || null;
            const distTicks = Math.round(Math.abs(p - liveCenterP) / domStep);

            const aged10sBp = Math.max(st.bp || 0, rawD.agedBp || 0), aged10sAp = Math.max(st.ap || 0, rawD.agedAp || 0);
            const aged10sBidAbs = rawD.agedBidExec || 0, aged10sAskAbs = rawD.agedAskExec || 0;
            const msFlashBp = rawD.flashBp || 0, msFlashAp = rawD.flashAp || 0;
            const totRawBp = aged10sBp + msFlashBp, totRawAp = aged10sAp + msFlashAp;

            const bidHeldAlive = (wStat && wStat.state === 'BID_INTACT') || (lastC.close > p + domStep * 0.65 && prevClosedC.close >= p - domStep * 0.25 && rawD.iceBid >= effCellBench * 0.90 && st.sell > st.buy * 1.65);
            const askCapAlive = !bidHeldAlive && ((wStat && wStat.state === 'ASK_INTACT') || (lastC.close < p - domStep * 0.65 && prevClosedC.close <= p + domStep * 0.25 && rawD.iceAsk >= effCellBench * 0.90 && st.buy > st.sell * 1.65));
            // REAL-TIME PRE-CLOSE ACTIVE ABSORPTION (Before candle closes!)
            const absBidAlive = !bidHeldAlive && (rawD.iceBid > 0 || (st.sell >= effCellBench * 1.25 && st.sell > st.buy * 1.60 && bRest >= liveRestBench * 1.15 && Math.abs(p - lastC.close) <= domStep * 3));
            const absAskAlive = !askCapAlive && (rawD.iceAsk > 0 || (st.buy >= effCellBench * 1.25 && st.buy > st.sell * 1.60 && aRest >= liveRestBench * 1.15 && Math.abs(p - lastC.close) <= domStep * 3));
            const brkBidAlive = !bidHeldAlive && (wStat && wStat.state === 'BID_BROKEN');
            const brkAskAlive = !askCapAlive && (wStat && wStat.state === 'ASK_BROKEN');
            const reclaimBidAlive = (wStat && wStat.state === 'BID_RECLAIMED');
            const reclaimAskAlive = (wStat && wStat.state === 'ASK_RECLAIMED');

            if (st.buy > 0 || st.sell > 0 || totRawBp > 0 || totRawAp > 0 || mag !== null || wStat !== null || absBidAlive || absAskAlive || distTicks <= 6 || ((bRest > 0 || aRest > 0) && distTicks <= 16)) {
                activeDomRows.push({ p, k, bRest, aRest, st, rawD, aged10sBp, aged10sAp, aged10sBidAbs, aged10sAskAbs, msFlashBp, msFlashAp, totRawBp, totRawAp, mag, bidHeldAlive, askCapAlive, absBidAlive, absAskAlive, brkBidAlive, brkAskAlive, reclaimBidAlive, reclaimAskAlive });
            }
        }

        let maxRowVal = 1, totExecBuy = 0, totExecSell = 0, totAged10sBp = 0, totAged10sAp = 0, totFlashBp = 0, totFlashAp = 0, totMsBidAdd = 0, totMsAskAdd = 0, nearBidRest = 0, nearAskRest = 0;
        activeDomRows.forEach(r => {
            totExecBuy += r.st.buy; totExecSell += r.st.sell; totAged10sBp += r.aged10sBp; totAged10sAp += r.aged10sAp;
            totFlashBp += r.msFlashBp; totFlashAp += r.msFlashAp; totMsBidAdd += r.rawD.msBidAdd; totMsAskAdd += r.rawD.msAskAdd;
            if (r.p <= liveCenterP && r.p >= liveCenterP - domStep * 8) nearBidRest += r.bRest;
            if (r.p >= liveCenterP && r.p <= liveCenterP + domStep * 8) nearAskRest += r.aRest;
            maxRowVal = Math.max(maxRowVal, r.st.buy, r.st.sell, r.totRawBp, r.totRawAp, r.bRest, r.aRest);
        });

        const aged10sPullDelta = totAged10sBp - totAged10sAp;
        const srvMs = obData.ms_telemetry || {};
        const msLiveDomDelta = (srvMs.ms_delta !== undefined) ? Number(srvMs.ms_delta) : ((totMsBidAdd - totFlashBp) - (totMsAskAdd - totFlashAp));
        const msSrvLabel = srvMs.dir_label || '⚪MS:NEU';

        // PILLAR 1: VALUE & POC
        const curVol = lastC.volume || 0, isFreshCandle = curVol < avgFlowVol * 0.28;
        const activePoc = isFreshCandle ? (prevClosedC.poc ?? (prevClosedC.high + prevClosedC.low) * 0.5) : (lastC.poc ?? (lastC.high + lastC.low) * 0.5);
        const activeVah = (isFreshCandle ? prevClosedC.vah : lastC.vah) || lastC.high;
        const activeVal = (isFreshCandle ? prevClosedC.val : lastC.val) || lastC.low;
        const effRvol = (isFreshCandle ? (curVol + (prevClosedC.volume || 0)) : curVol) / Math.max(avgFlowVol, 0.001);

        const vaWin = candles.slice(-6);
        let pocUp = 0, pocDn = 0, vaUp = 0, vaDn = 0;
        for (let m = 1; m < vaWin.length; m++) {
            if (vaWin[m].poc != null && vaWin[m - 1].poc != null) { if (vaWin[m].poc > vaWin[m - 1].poc + domStep * 0.15) pocUp++; else if (vaWin[m].poc < vaWin[m - 1].poc - domStep * 0.15) pocDn++; }
            if (vaWin[m].vah != null && vaWin[m - 1].vah != null && vaWin[m].val != null && vaWin[m - 1].val != null) { if (vaWin[m].vah > vaWin[m - 1].vah && vaWin[m].val >= vaWin[m - 1].val) vaUp++; else if (vaWin[m].val < vaWin[m - 1].val && vaWin[m].vah <= vaWin[m - 1].vah) vaDn++; }
        }
        let p1Score = (lastC.close > activePoc + domStep * 0.2 ? 10 : (lastC.close < activePoc - domStep * 0.2 ? -10 : 0)) + (lastC.close > activeVah ? 8 : (lastC.close < activeVal ? -8 : 0)) + Math.max(-16, Math.min(16, (pocUp - pocDn) * 5 + (vaUp - vaDn) * 4));
        const p1State = p1Score >= 12 ? 'BULL' : (p1Score <= -12 ? 'BEAR' : 'NEU');
        const p1Txt = `POC:${pocUp}↑/${pocDn}↓ VA:${vaUp}↑/${vaDn}↓`;

        // PILLAR 2: FUEL (OI + 5c CVD + SPOT vs PERP)
        const oiActive = oiState.active && (Date.now() - oiState.updatedAt < 30000);
        const oiDeltaVal = oiActive ? oiState.oiDelta : 0;
        const oiBuilding = oiActive && oiDeltaVal > 0 && (oiState.consistency === 'CONSISTENT_UP' || oiState.consistency === 'MILD_UP');
        const oiUnwinding = oiActive && oiDeltaVal < 0 && (oiState.consistency === 'CONSISTENT_DOWN' || oiState.consistency === 'MILD_DOWN');
        const oiTxt = oiActive ? `OI:${oiDeltaVal >= 0 ? '+' : ''}${fmt(oiDeltaVal)}(${oiBuilding ? 'Build' : (oiUnwinding ? 'Unwind' : 'Flat')})` : 'OI:SYNC';

        const fuelWin = candles.slice(-5);
        const cvd5c = fuelWin.reduce((s, x) => s + (x.delta || 0), 0);
        const pxMove5c = fuelWin.length >= 2 ? (lastC.close - fuelWin[0].open) : (lastC.close - lastC.open);

        let p2Score = 0, fuelVerdict = 'NEUTRAL FUEL';
        if (pxMove5c > domStep * 0.5) {
            if (cvd5c > 0 && !oiUnwinding) { p2Score = oiBuilding ? 24 : 14; fuelVerdict = oiBuilding ? 'REAL BUY (+OI/+CVD)' : 'TAKER BUY'; }
            else if (oiUnwinding) { p2Score = -10; fuelVerdict = '⚠️ SHORT-COVER (-OI)'; }
            else { p2Score = 4; fuelVerdict = 'CVD DIV'; }
        } else if (pxMove5c < -domStep * 0.5) {
            if (cvd5c < 0 && !oiUnwinding) { p2Score = oiBuilding ? -24 : -14; fuelVerdict = oiBuilding ? 'REAL SELL (+OI/-CVD)' : 'TAKER SELL'; }
            else if (oiUnwinding) { p2Score = 10; fuelVerdict = '⚠️ LONG-UNWIND (-OI)'; }
            else { p2Score = -4; fuelVerdict = 'CVD DIV'; }
        }
        const p2State = p2Score >= 12 ? 'BULL' : (p2Score <= -12 ? 'BEAR' : 'NEU');

        // PILLAR 3: LIVE INTENT
        let p3Score = 0, intentNotes = [];
        if (aged10sPullDelta < -effCellBench * 0.18) { p3Score += 14; intentNotes.push('AskPulled↑'); }
        else if (aged10sPullDelta > effCellBench * 0.18) { p3Score -= 14; intentNotes.push('BidPulled↓'); }
        if (dispBullLevels > dispBearLevels) { p3Score += 10; intentNotes.push(`BuyDisp(${dispBullLevels})`); }
        else if (dispBearLevels > dispBullLevels) { p3Score -= 10; intentNotes.push(`SellDisp(${dispBearLevels})`); }
        if (nearBidRest > nearAskRest * 1.35 && nearBidRest >= effCellBench * 1.2) { p3Score += 6; intentNotes.push('BidBook↑'); }
        else if (nearAskRest > nearBidRest * 1.35 && nearAskRest >= effCellBench * 1.2) { p3Score -= 6; intentNotes.push('AskBook↓'); }
        const p3State = p3Score >= 10 ? 'BULL' : (p3Score <= -10 ? 'BEAR' : 'NEU');
        const p3Txt = intentNotes.length ? intentNotes.join(' + ') : `10sPΔ:${fmt(aged10sPullDelta)}`;

        // PILLAR 4: WALLS
        const nearestBidWall = activeBidWalls.filter(w => w.price <= lastC.close + domStep * 0.5).sort((a, b) => b.price - a.price)[0] || null;
        const nearestAskWall = activeAskWalls.filter(w => w.price >= lastC.close - domStep * 0.5).sort((a, b) => a.price - b.price)[0] || null;
        const freshBrkBid = brokenBidWalls.filter(w => w.age <= 2 && lastC.close < w.price - domStep * 0.3).sort((a, b) => a.age - b.age)[0] || null;
        const freshBrkAsk = brokenAskWalls.filter(w => w.age <= 2 && lastC.close > w.price + domStep * 0.3).sort((a, b) => a.age - b.age)[0] || null;
        let p4Score = (nearestBidWall ? Math.min(22, Math.round(nearestBidWall.x * 7)) : 0) - (nearestAskWall ? Math.min(22, Math.round(nearestAskWall.x * 7)) : 0) + (reclaimedBidWalls.length ? 14 : 0) - (reclaimedAskWalls.length ? 14 : 0) + (freshBrkAsk && !nearestAskWall ? 12 : 0) - (freshBrkBid && !nearestBidWall ? 12 : 0);
        const p4State = p4Score >= 10 ? 'BULL' : (p4Score <= -10 ? 'BEAR' : 'NEU');

        // SPOT vs PERP + LIQUIDATIONS TRAP DETECTOR
        const spInfo = obData.spot_perp || { spot_cvd_5m: 0, perp_cvd_5m: 0 };
        const liq3m = obData.liq_3m || { long_usd: 0, short_usd: 0 };
        const spotBullTrap = spInfo.perp_cvd_5m > 0 && spInfo.spot_cvd_5m < 0 && pxMove5c > domStep * 0.4;
        const spotShortTrap = spInfo.perp_cvd_5m < 0 && spInfo.spot_cvd_5m > 0 && pxMove5c < -domStep * 0.4;

        const isBullTrap = (pxMove5c > domStep * 0.4) && (spotBullTrap || (oiUnwinding && aged10sPullDelta >= 0) || (nearestAskWall !== null && (nearestAskWall.price - lastC.close) <= domStep * 5.0 && p2Score <= 4) || (aged10sPullDelta > effCellBench * 0.25 && !nearestBidWall));
        const isShortTrap = (pxMove5c < -domStep * 0.4) && (spotShortTrap || (oiUnwinding && aged10sPullDelta <= 0) || (nearestBidWall !== null && (lastC.close - nearestBidWall.price) <= domStep * 5.0 && p2Score >= -4) || (aged10sPullDelta < -effCellBench * 0.25 && !nearestAskWall));

        const rawUnifiedScore = Math.max(-100, Math.min(100, Math.round(p1Score + p2Score + p3Score + p4Score)));
        const bullPillars = [p1State, p2State, p3State, p4State].filter(x => x === 'BULL').length;
        const bearPillars = [p1State, p2State, p3State, p4State].filter(x => x === 'BEAR').length;

        if (!window._fourPillar || window._fourPillar.sym !== symbol || window._fourPillar.tf !== tf) {
            window._fourPillar = { sym: symbol, tf: tf, ver: -1, smoothSc: rawUnifiedScore, trend: 'BALANCE', originPx: null };
        }
        const FP = window._fourPillar;
        if (FP.ver !== dataVersion) {
            FP.ver = dataVersion;
            FP.smoothSc = Math.round(FP.smoothSc * 0.55 + rawUnifiedScore * 0.45);
            if (FP.trend === 'BULL') {
                if (FP.smoothSc <= -28 && bearPillars >= 2 && !isShortTrap) { FP.trend = 'BEAR'; FP.originPx = nearestAskWall ? nearestAskWall.price : activeVah; }
                else if (FP.smoothSc < 8) { FP.trend = 'BALANCE'; FP.originPx = null; }
                else if (nearestBidWall && (!FP.originPx || nearestBidWall.price > FP.originPx)) FP.originPx = nearestBidWall.price;
            } else if (FP.trend === 'BEAR') {
                if (FP.smoothSc >= 28 && bullPillars >= 2 && !isBullTrap) { FP.trend = 'BULL'; FP.originPx = nearestBidWall ? nearestBidWall.price : activeVal; }
                else if (FP.smoothSc > -8) { FP.trend = 'BALANCE'; FP.originPx = null; }
                else if (nearestAskWall && (!FP.originPx || nearestAskWall.price < FP.originPx)) FP.originPx = nearestAskWall.price;
            } else {
                if (FP.smoothSc >= 28 && bullPillars >= 2 && !isBullTrap) { FP.trend = 'BULL'; FP.originPx = nearestBidWall ? nearestBidWall.price : activeVal; }
                else if (FP.smoothSc <= -28 && bearPillars >= 2 && !isShortTrap) { FP.trend = 'BEAR'; FP.originPx = nearestAskWall ? nearestAskWall.price : activeVah; }
            }
        }

        const htfBias = (htfFlow && htfFlow.bias) ? htfFlow.bias : 'NEU', htfLbl = (htfFlow && htfFlow.label) ? htfFlow.label : 'HTF:SYNC', scVal = FP.smoothSc;
        let unifiedState = 'BALANCE', scalpFinalTxt = `⚖️ BALANCE / WAIT (${scVal >= 0 ? '+' : ''}${scVal} | ${p1Txt})`, scalpFinalCol = '#ffca28', battleWinner = `⚖️ [${tf.toUpperCase()}] BALANCE — WAIT`, bwCol = '#ffca28';

        if (isBullTrap && FP.trend !== 'BULL') {
            unifiedState = 'BULL_TRAP'; scalpFinalTxt = `⚠️ BULL TRAP / FAKE PUMP (${spotBullTrap ? 'Spot/Perp Div' : fuelVerdict} — NO LONG)`; scalpFinalCol = '#ffab00'; battleWinner = `⚠️ BULL TRAP — AVOID LONG!`; bwCol = '#ffab00';
        } else if (isShortTrap && FP.trend !== 'BEAR') {
            unifiedState = 'SHORT_TRAP'; scalpFinalTxt = `⚠️ SHORT TRAP / FAKE DUMP (${spotShortTrap ? 'Spot/Perp Div' : fuelVerdict} — NO SHORT)`; scalpFinalCol = '#ffab00'; battleWinner = `⚠️ SHORT TRAP — AVOID SHORT!`; bwCol = '#ffab00';
        } else if (FP.trend === 'BULL') {
            const isPullback = (lastC.close < activePoc || lastC.close < lastC.open);
            unifiedState = isPullback ? 'BULL_PULLBACK' : 'BULL_CONFIRMED';
            scalpFinalCol = isPullback ? '#00e5ff' : '#00e676';
            scalpFinalTxt = isPullback ? `📈 UPTREND PULLBACK (+${scVal} | Hold > ${FP.originPx ? FP.originPx.toFixed(dec) : activeVal.toFixed(dec)})` : `🟢 BULL CONFIRMED (+${scVal} | ${bullPillars}/4 | ${fuelVerdict})`;
            battleWinner = isPullback ? `📈 UPTREND PULLBACK — Hold > ${FP.originPx ? FP.originPx.toFixed(dec) : activeVal.toFixed(dec)}` : `🟢 REAL UPTREND: ${p1Txt} + ${fuelVerdict}`;
            bwCol = scalpFinalCol;
        } else if (FP.trend === 'BEAR') {
            const isPullback = (lastC.close > activePoc || lastC.close > lastC.open);
            unifiedState = isPullback ? 'BEAR_PULLBACK' : 'BEAR_CONFIRMED';
            scalpFinalCol = isPullback ? '#ff9100' : '#ff1744';
            scalpFinalTxt = isPullback ? `📉 DOWNTREND PULLBACK (${scVal} | Hold < ${FP.originPx ? FP.originPx.toFixed(dec) : activeVah.toFixed(dec)})` : `🔴 SHORT CONFIRMED (${scVal} | ${bearPillars}/4 | ${fuelVerdict})`;
            battleWinner = isPullback ? `📉 DOWNTREND PULLBACK — Hold < ${FP.originPx ? FP.originPx.toFixed(dec) : activeVah.toFixed(dec)}` : `🔴 REAL DOWNTREND: ${p1Txt} + ${fuelVerdict}`;
            bwCol = scalpFinalCol;
        }

        const intraFinalCol = htfBias === 'BULL' ? '#00e676' : (htfBias === 'BEAR' ? '#ff1744' : '#ffca28');
        const intraFinalTxt = `${htfLbl} | SP:${fmt(spInfo.spot_cvd_5m)}/${fmt(spInfo.perp_cvd_5m)} | 💥L:${(liq3m.long_usd/1000).toFixed(0)}k S:${(liq3m.short_usd/1000).toFixed(0)}k`;

        const vBox = document.getElementById('masterVerdictBox'), vTitle = document.getElementById('masterVerdictTitle'), vReasons = document.getElementById('masterVerdictReasons');
        if (vBox && vTitle) {
            vTitle.style.whiteSpace = 'nowrap'; vTitle.style.overflow = 'hidden'; vTitle.style.textOverflow = 'ellipsis';
            vBox.style.borderColor = scalpFinalCol;
            vBox.style.background = unifiedState === 'BULL_CONFIRMED' ? 'rgba(0,230,118,0.14)' : (unifiedState === 'BEAR_CONFIRMED' ? 'rgba(255,23,68,0.14)' : 'rgba(20,25,38,0.92)');
            vTitle.innerHTML = `<span style="color:${scalpFinalCol};font-weight:bold;">⚡ [${tf.toUpperCase()}]: ${scalpFinalTxt}</span><span style="color:#546e7a;margin:0 8px;">|</span><span style="color:${intraFinalCol};font-weight:bold;">${intraFinalTxt}</span>`;
            if (vReasons) { vReasons.style.display = 'none'; vReasons.innerText = ''; }
        }

        const allMags = nakedPocs.map(n => ({ p: n.price, lbl: `nPOC:${n.price.toFixed(dec)}` })).concat(unfinishedLevels.map(u => ({ p: u.price, lbl: `${u.type}:${u.price.toFixed(dec)}` })));
        const magAbove = allMags.filter(m => m.p > lastC.close).sort((a, b) => a.p - b.p)[0] || null;
        const magBelow = allMags.filter(m => m.p < lastC.close).sort((a, b) => b.p - a.p)[0] || null;

        const scalpMeterList = [
            { name: '1. [Pillar 1] Trend & Value (POC + VA)', state: p1State, val: `${p1Txt} (${p1Score}pt)` },
            { name: '2. [Pillar 2] Fuel (OI + 5c CVD)', state: p2State, val: `${fuelVerdict} | CVD5c:${fmt(cvd5c)}` },
            { name: '3. [Pillar 3] Intent (DOM + 10sPΔ)', state: p3State, val: `${p3Txt} (${p3Score}pt)` },
            { name: '4. [Pillar 4] Walls (BID-HELD / ASK-CAP)', state: p4State, val: `B:${nearestBidWall ? nearestBidWall.price.toFixed(dec) : '--'} | A:${nearestAskWall ? nearestAskWall.price.toFixed(dec) : '--'}` },
            { name: '5. Spot vs Perp (5m CVD)', state: spotBullTrap ? 'BEAR' : (spotShortTrap ? 'BULL' : 'NEU'), val: `Spot:${fmt(spInfo.spot_cvd_5m)} | Perp:${fmt(spInfo.perp_cvd_5m)}` },
            { name: '6. Fake Move / Trap Radar', state: 'NEU', val: isBullTrap ? '⚠️ BULL TRAP' : (isShortTrap ? '⚠️ SHORT TRAP' : '✅ CLEAN') }
        ];
        const intraMeterList = [
            { name: '1. HTF Context', state: htfBias === 'BULL' ? 'BULL' : (htfBias === 'BEAR' ? 'BEAR' : 'NEU'), val: `${htfLbl}` },
            { name: '2. Live Open Interest', state: 'NEU', val: oiTxt },
            { name: '3. Liquidations (3m USD)', state: 'NEU', val: `Long:$${(liq3m.long_usd/1000).toFixed(1)}k | Short:$${(liq3m.short_usd/1000).toFixed(1)}k` },
            { name: '4. Nearest Magnets (TP)', state: 'NEU', val: `Up:${magAbove ? magAbove.lbl : '--'} | Dn:${magBelow ? magBelow.lbl : '--'}` },
            { name: '5. Session CVD & RVOL', state: macroInfo.totalCvd > 0 ? 'BULL' : (macroInfo.totalCvd < 0 ? 'BEAR' : 'NEU'), val: `CVD:${fmt(macroInfo.totalCvd)} | RVOL:${effRvol.toFixed(1)}x` },
            { name: '6. Persistent Swing SMT', state: smtState.bias === 1 ? 'BULL' : (smtState.bias === -1 ? 'BEAR' : 'NEU'), val: smtState.text }
        ];

        const sBullCnt = scalpMeterList.filter(x => x.state === 'BULL').length, sBearCnt = scalpMeterList.filter(x => x.state === 'BEAR').length, sNeuCnt = scalpMeterList.filter(x => x.state === 'NEU').length;
        const iBullCnt = intraMeterList.filter(x => x.state === 'BULL').length, iBearCnt = intraMeterList.filter(x => x.state === 'BEAR').length, iNeuCnt = intraMeterList.filter(x => x.state === 'NEU').length;

        if (meterModal && meterModal.style.display === 'block') {
            const renderRows = list => list.map(item => {
                const badge = item.state === 'BULL' ? '<span style="color:#00e676;font-weight:bold;">🟢 BULL</span>' : (item.state === 'BEAR' ? '<span style="color:#ff1744;font-weight:bold;">🔴 BEAR</span>' : '<span style="color:#ffca28;">🟡 INFO</span>');
                return `<div style="display:flex;justify-content:space-between;border-bottom:1px solid #1e2638;padding:4px 0;font-size:11px;"><span>${item.name}</span><span><code style="color:#90a4ae;margin-right:6px;">${item.val}</code>${badge}</span></div>`;
            }).join('');
            document.getElementById('meterModalBody').innerHTML = `
                <div class="rule-sec" style="grid-column:1 / -1;border-color:${scalpFinalCol};background:#0e1422;">
                    <h4 style="color:${scalpFinalCol};">🏛️ V6 UNIFIED ORDERFLOW VERDICT</h4>
                    <div style="font-size:11.5px;"><b>Decision:</b> <code style="color:${scalpFinalCol};">${scalpFinalTxt}</code> | <b>Context:</b> <code style="color:${intraFinalCol};">${intraFinalTxt}</code></div>
                </div>
                <div class="rule-sec" style="border-color:${scalpFinalCol};"><h4 style="color:${scalpFinalCol};">⚡ [${tf.toUpperCase()}] CORE</h4>${renderRows(scalpMeterList)}</div>
                <div class="rule-sec" style="border-color:${intraFinalCol};"><h4 style="color:${intraFinalCol};">🌊 CONTEXT &amp; MAGNETS</h4>${renderRows(intraMeterList)}</div>`;
        }

        latestEngineSummary = {
            symbol, timeframe: tf, live_price: lastC.close, unified_state: unifiedState, unified_verdict: scalpFinalTxt, unified_smooth_score: scVal,
            locked_trend: { direction: FP.trend, origin_invalidation: FP.originPx },
            fake_move_alerts: { bull_trap_fake_pump: isBullTrap, short_trap_fake_dump: isShortTrap, spot_bull_trap: spotBullTrap, spot_short_trap: spotShortTrap },
            spot_perp_5m: spInfo, liq_3m_usd: liq3m,
            pillars: {
                p1_value_trend: { state: p1State, score: p1Score, detail: p1Txt, vah: activeVah, poc: activePoc, val: activeVal },
                p2_fuel_oi_cvd: { state: p2State, score: p2Score, verdict: fuelVerdict, cvd_5c: Math.round(cvd5c), oi_label: oiTxt },
                p3_live_intent: { state: p3State, score: p3Score, detail: p3Txt, pull_10s_delta: Math.round(aged10sPullDelta), book_bids: Math.round(nearBidRest), book_asks: Math.round(nearAskRest) },
                p4_turn_walls: { state: p4State, score: p4Score, bid_held: nearestBidWall, ask_cap: nearestAskWall, broken_bid: freshBrkBid, broken_ask: freshBrkAsk }
            },
            recent_8_candles: candles.slice(-8).map(x => ({ t: new Date(x.start).toTimeString().slice(0, 5), o: x.open, h: x.high, l: x.low, c: x.close, vol: Math.round(x.volume || 0), rvol: Number(((x.volume || 0) / avgFlowVol).toFixed(2)), delta: Math.round(x.delta || 0), poc: x.poc })),
            htf_context: htfFlow, swing_smt: smtState.text,
            targets: { mag_above: magAbove ? magAbove.lbl : null, mag_below: magBelow ? magBelow.lbl : null, cdh: dayLevels.cdh, cdl: dayLevels.cdl }
        };

        if (!showDOM || domW <= 0) return;

        const domX = chartW + yAxisW, headerH = 92;
        ctx.fillStyle = '#0a0d14'; ctx.fillRect(domX, 0, domW, H);
        ctx.strokeStyle = '#00e5ff'; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(domX, 0); ctx.lineTo(domX, H); ctx.stroke();
        ctx.fillStyle = '#141926'; ctx.fillRect(domX + 1, 0, domW - 1, headerH);
        ctx.strokeStyle = '#263147'; ctx.beginPath(); ctx.moveTo(domX, headerH); ctx.lineTo(domX + domW, headerH); ctx.stroke();

        ctx.font = 'bold 8.5px monospace'; ctx.textAlign = 'left'; ctx.textBaseline = 'middle';
        ctx.fillStyle = '#00e5ff'; ctx.fillText(`⚡DOM:${fmt(totExecBuy)}B/${fmt(totExecSell)}S msΔ:${msLiveDomDelta >= 0 ? '+' : ''}${fmt(msLiveDomDelta)} [${msSrvLabel}]`, domX + 6, 11);
        ctx.fillStyle = bwCol; ctx.fillText(battleWinner, domX + 6, 25);

        const halfBoxW = Math.floor((domW - 20) * 0.5), b1X = domX + 6, b2X = b1X + halfBoxW + 6, bY = 35, bH = 36;
        ctx.fillStyle = '#0e131d'; ctx.fillRect(b1X, bY, halfBoxW, bH); ctx.strokeStyle = scalpFinalCol; ctx.lineWidth = 1.2; ctx.strokeRect(b1X, bY, halfBoxW, bH);
        ctx.textAlign = 'center'; ctx.font = 'bold 8px monospace'; ctx.fillStyle = '#cfd8dc'; ctx.fillText(`⚡${tf.toUpperCase()} [🟢${sBullCnt} 🔴${sBearCnt} ⚪${sNeuCnt}]`, b1X + halfBoxW * 0.5, bY + 10);
        ctx.font = 'bold 9px monospace'; ctx.fillStyle = scalpFinalCol; ctx.fillText(scalpFinalTxt.slice(0, 30), b1X + halfBoxW * 0.5, bY + 25);

        ctx.fillStyle = '#0e131d'; ctx.fillRect(b2X, bY, halfBoxW, bH); ctx.strokeStyle = intraFinalCol; ctx.strokeRect(b2X, bY, halfBoxW, bH);
        ctx.font = 'bold 8px monospace'; ctx.fillStyle = '#cfd8dc'; ctx.fillText(`🌊SP/LIQ [🟢${iBullCnt} 🔴${iBearCnt} ⚪${iNeuCnt}]`, b2X + halfBoxW * 0.5, bY + 10);
        ctx.font = 'bold 9px monospace'; ctx.fillStyle = intraFinalCol; ctx.fillText(intraFinalTxt.slice(0, 30), b2X + halfBoxW * 0.5, bY + 25);

        const pxScaleW = isMobile ? 64 : 78, battleAreaW = domW - pxScaleW, halfBattleW = battleAreaW * 0.5, domSpineX = domX + halfBattleW, domPxScaleX = domX + battleAreaW;
        ctx.fillStyle = '#90a4ae'; ctx.font = 'bold 8px monospace'; ctx.textAlign = 'center';
        ctx.fillText('◀ BID [S | ✅/⏳/💔 | 🧊/🎭]', domX + halfBattleW * 0.5, 82);
        ctx.fillText('ASK [B | ✅/⏳/💔 | 🧊/🎭] ▶', domSpineX + halfBattleW * 0.5, 82);
        ctx.fillStyle = '#ffeb3b'; ctx.fillText('PRICE', domPxScaleX + pxScaleW * 0.5, 82);

        const rH = 24, maxVisDomRows = Math.max(1, Math.floor((H - headerH - 6) / rH));
        const startIdx = Math.max(0, Math.min(Math.max(0, activeDomRows.length - maxVisDomRows), Math.floor((activeDomRows.length - maxVisDomRows) * 0.5 - domScrollRows)));
        let ry = headerH + 2;

        activeDomRows.slice(startIdx, startIdx + maxVisDomRows).forEach((row, idx) => {
            const { p, bRest, aRest, st, rawD, aged10sBp, aged10sAp, aged10sBidAbs, aged10sAskAbs, msFlashBp, msFlashAp, totRawBp, totRawAp, mag, bidHeldAlive, askCapAlive, absBidAlive, absAskAlive, brkBidAlive, brkAskAlive, reclaimBidAlive, reclaimAskAlive } = row;
            const isCurrentRow = Math.abs(p - liveCenterP) < domStep * 0.4;
            ctx.fillStyle = isCurrentRow ? 'rgba(255,235,59,0.16)' : (idx % 2 === 0 ? '#0c1018' : '#101520');
            ctx.fillRect(domX + 1, ry, domW - 1, rH);

            const bSpoofPct = (aged10sBp + st.sell) > 0 ? Math.round((aged10sBp / (aged10sBp + st.sell)) * 100) : 0;
            const aSpoofPct = (aged10sAp + st.buy) > 0 ? Math.round((aged10sAp / (aged10sAp + st.buy)) * 100) : 0;

            if (st.sell > 0) { ctx.fillStyle = 'rgba(255,23,68,0.55)'; ctx.fillRect(domSpineX - halfBattleW * Math.min(1, st.sell / maxRowVal), ry + 2, halfBattleW * Math.min(1, st.sell / maxRowVal), 10); }
            if (totRawBp > 0) { ctx.fillStyle = aged10sBp > 0 ? 'rgba(255,64,129,0.45)' : 'rgba(255,128,171,0.25)'; ctx.fillRect(domSpineX - halfBattleW * Math.min(1, totRawBp / maxRowVal), ry + 12, halfBattleW * Math.min(1, totRawBp / maxRowVal), 10); }

            ctx.textAlign = 'right'; ctx.textBaseline = 'middle'; ctx.font = 'bold 8px monospace';
            ctx.fillStyle = reclaimBidAlive ? '#00e676' : (bidHeldAlive ? '#00e5ff' : (absBidAlive ? '#ffeb3b' : (brkBidAlive ? '#ff4081' : '#ff8a80')));
            const winBidTag = reclaimBidAlive ? '🔥RCLM ' : (bidHeldAlive ? '✅HELD ' : (absBidAlive ? '⏳ABS ' : (brkBidAlive ? '💔BRK ' : '')));
            ctx.fillText(`${winBidTag}S:${fmt(st.sell)} (R:${fmt(bRest)})`, domSpineX - 4, ry + 7);

            if (aged10sBp > 0 || aged10sBidAbs > 0 || msFlashBp > 0 || rawD.iceBid > 0) {
                ctx.font = '7.5px monospace'; ctx.fillStyle = rawD.iceBid > 0 ? '#00e5ff' : (aged10sBp > 0 ? '#ff4081' : '#90a4ae');
                ctx.fillText(`${rawD.iceBid > 0 ? `🧊+${fmt(rawD.iceBid)} ` : ''}${aged10sBp > 0 ? `🎭10sP:${fmt(aged10sBp)}(${bSpoofPct}%) ` : ''}${msFlashBp > 0 ? `⚡F:${fmt(msFlashBp)}` : ''}`.trim(), domSpineX - 4, ry + 18);
            }

            if (st.buy > 0) { ctx.fillStyle = 'rgba(0,230,118,0.55)'; ctx.fillRect(domSpineX, ry + 2, halfBattleW * Math.min(1, st.buy / maxRowVal), 10); }
            if (totRawAp > 0) { ctx.fillStyle = aged10sAp > 0 ? 'rgba(224,64,251,0.45)' : 'rgba(234,128,252,0.25)'; ctx.fillRect(domSpineX, ry + 12, halfBattleW * Math.min(1, totRawAp / maxRowVal), 10); }

            ctx.textAlign = 'left'; ctx.font = 'bold 8px monospace';
            ctx.fillStyle = reclaimAskAlive ? '#ff5252' : (askCapAlive ? '#ff9100' : (absAskAlive ? '#ffeb3b' : (brkAskAlive ? '#00e5ff' : '#69f0ae')));
            const winAskTag = reclaimAskAlive ? ' 🔥REJ' : (askCapAlive ? ' ✅CAP' : (absAskAlive ? ' ⏳ABS' : (brkAskAlive ? ' 💔BRK' : '')));
            ctx.fillText(`B:${fmt(st.buy)} (R:${fmt(aRest)})${winAskTag}`, domSpineX + 4, ry + 7);

            if (aged10sAp > 0 || aged10sAskAbs > 0 || msFlashAp > 0 || rawD.iceAsk > 0) {
                ctx.font = '7.5px monospace'; ctx.fillStyle = rawD.iceAsk > 0 ? '#ff9100' : (aged10sAp > 0 ? '#e040fb' : '#90a4ae');
                ctx.fillText(`${rawD.iceAsk > 0 ? `🧊+${fmt(rawD.iceAsk)} ` : ''}${aged10sAp > 0 ? `🎭10sP:${fmt(aged10sAp)}(${aSpoofPct}%) ` : ''}${msFlashAp > 0 ? `⚡F:${fmt(msFlashAp)}` : ''}`.trim(), domSpineX + 4, ry + 18);
            }

            ctx.fillStyle = isCurrentRow ? '#ffeb3b' : (mag ? 'rgba(224,64,251,0.22)' : '#161c2b'); ctx.fillRect(domPxScaleX, ry, pxScaleW, rH);
            ctx.textAlign = 'center'; ctx.font = isCurrentRow ? 'bold 9.5px monospace' : 'bold 9px monospace';
            ctx.fillStyle = isCurrentRow ? '#000' : (p > lastC.close ? '#ff8a80' : '#69f0ae');
            ctx.fillText(p.toFixed(dec), domPxScaleX + pxScaleW * 0.5, ry + 7);

            let subLbl = mag ? mag.lbl : (reclaimBidAlive ? '🔥RCLM' : (reclaimAskAlive ? '🔥REJ' : (bidHeldAlive ? '✅BID-H' : (askCapAlive ? '✅ASK-C' : (absBidAlive ? '⏳ABS-B' : (absAskAlive ? '⏳ABS-A' : (brkBidAlive ? '💔BRK-B' : (brkAskAlive ? '💔BRK-A' : ''))))))));
            if (subLbl) { ctx.font = 'bold 7.5px monospace'; ctx.fillStyle = isCurrentRow ? '#000' : '#ffeb3b'; ctx.fillText(subLbl, domPxScaleX + pxScaleW * 0.5, ry + 18); }

            ctx.strokeStyle = '#1b2234'; ctx.beginPath(); ctx.moveTo(domX, ry + rH); ctx.lineTo(domX + domW, ry + rH); ctx.stroke();
            ry += rH;
        });

        ctx.strokeStyle = '#00e5ff'; ctx.lineWidth = 1.5; ctx.beginPath(); ctx.moveTo(domSpineX, headerH); ctx.lineTo(domSpineX, ry); ctx.stroke();
        ctx.strokeStyle = '#2c354d'; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(domPxScaleX, headerH); ctx.lineTo(domPxScaleX, H); ctx.stroke();
    } catch (domErr) { console.error("DOM render error:", domErr); }
}

setInterval(() => { if (!document.hidden) fetchData(); }, 2500);
setInterval(() => { if (!document.hidden) fetchSmtPeer(); }, 15000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) fetchData(true); });
fetchData(true);
fetchSmtPeer();
requestAnimationFrame(drawLoop);
</script>
</body>
</html>"""

@app.route("/hello")
def hello():
    return "SA Footprint Engine V6 OK"


@app.route("/api/test")
def api_test():
    return jsonify({"status": "ok", "message": "API working", "version": "V6"})


@app.route("/api/db-test")
def db_test():
    if not TURSO_DATABASE_URL:
        return jsonify({"ok": False, "error": "Turso env variables missing"}), 500
    try:
        with create_client_sync(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN) as client:
            result = client.execute("SELECT COUNT(*) AS count FROM candles")
            return jsonify({"ok": True, "turso": "connected", "candles": result.rows[0][0]})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/status")
def api_status():
    with lock:
        return jsonify({
            "status": "ok",
            "version": "V6",
            "rolling_hours": 48,
            "symbols": {s: dict(last_trade[s]) for s in SYMBOLS},
            "timeframes": list(TIMEFRAMES.keys()),
            "price_steps": PRICE_STEP,
            "collector": dict(collector_state),
            "process": {
                "thread_alive": collector_thread is not None and collector_thread.is_alive(),
                "thread_name": collector_thread.name if collector_thread else None,
            },
            "orderbook": {
                s: {
                    "synchronized": orderbook[s]["initialized"],
                    "resyncing": orderbook[s]["resyncing"],
                    "last_update_id": orderbook[s]["last_update_id"],
                    "sequence_errors": orderbook[s]["sequence_errors"],
                    "resync_count": orderbook[s]["resync_count"],
                    "bid_count": len(orderbook[s]["bids"]),
                    "ask_count": len(orderbook[s]["asks"]),
                }
                for s in SYMBOLS
            },
        })


client_oi_cache = {sym: {"oi": 0.0, "oi_delta": 0.0, "updated_ms": 0} for sym in SYMBOLS}


def _calc_htf_snapshot(symbol, tf_k):
    hist = list(candles[symbol].get(tf_k, []))[-5:]
    curr = current_candles[symbol].get(tf_k)
    if curr is not None:
        c_fin = finalize_candle(curr)
        if not hist or c_fin["start"] != hist[-1]["start"]:
            hist.append(c_fin)
    if not hist:
        return {"tf": tf_k, "dir": "NEU", "score": 0, "poc": None, "delta": 0}

    last_h = hist[-1]
    prev_h = hist[-2] if len(hist) >= 2 else last_h
    l_cls, l_opn = float(last_h.get("close", 0.0)), float(last_h.get("open", 0.0))
    l_poc = float(last_h["poc"]) if last_h.get("poc") is not None else (float(last_h["high"]) + float(last_h["low"])) * 0.5
    p_poc = float(prev_h["poc"]) if prev_h.get("poc") is not None else (float(prev_h["high"]) + float(prev_h["low"])) * 0.5
    l_delta = float(last_h.get("delta", 0.0))
    sum_delta = sum(float(x.get("delta", 0.0)) for x in hist[-3:])

    sc = 0
    sc += 18 if l_cls > l_poc else (-18 if l_cls < l_poc else 0)
    if len(hist) >= 2:
        sc += 14 if l_poc > p_poc else (-14 if l_poc < p_poc else 0)
    sc += 10 if l_cls > l_opn else (-10 if l_cls < l_opn else 0)
    sc += 8 if l_delta > 0 else (-8 if l_delta < 0 else 0)
    sc += 8 if sum_delta > 0 else (-8 if sum_delta < 0 else 0)

    return {
        "tf": tf_k,
        "dir": "BULL" if sc >= 12 else ("BEAR" if sc <= -12 else "NEU"),
        "score": sc,
        "poc": round(l_poc, 6),
        "delta": round(l_delta, 2),
    }


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "BTCUSDT").upper()
    timeframe = request.args.get("timeframe", "1m").lower()
    try:
        limit = max(1, min(int(request.args.get("limit", 100)), 500))
    except ValueError:
        limit = 100

    if symbol not in SYMBOLS or timeframe not in TIMEFRAMES:
        return jsonify({"status": "error", "message": "Invalid symbol or timeframe"}), 400

    with lock:
        finished = list(candles[symbol][timeframe])[-limit:]
        current = current_candles[symbol][timeframe]
        if current is not None:
            current_final = finalize_candle(current)
            if not finished or current_final["start"] != finished[-1]["start"]:
                finished.append(current_final)

        d_curr = current_candles[symbol].get("1d")
        d_hist = candles[symbol].get("1d")
        cdh = float(d_curr["high"]) if d_curr else (max(float(x["high"]) for x in finished) if finished else None)
        cdl = float(d_curr["low"]) if d_curr else (min(float(x["low"]) for x in finished) if finished else None)
        pdh = float(d_hist[-1]["high"]) if d_hist and len(d_hist) > 0 else None
        pdl = float(d_hist[-1]["low"]) if d_hist and len(d_hist) > 0 else None

        if timeframe in ("1m", "3m", "5m"):
            htf1_k, htf2_k = "15m", "1h"
        elif timeframe in ("15m", "30m"):
            htf1_k, htf2_k = "1h", "4h"
        else:
            htf1_k, htf2_k = "4h", "1d"

        h1_s = _calc_htf_snapshot(symbol, htf1_k)
        h2_s = _calc_htf_snapshot(symbol, htf2_k)
        htf_comb = int(h1_s["score"]) if (h2_s["dir"] == "NEU" and h1_s["dir"] != "NEU") else int(round(h1_s["score"] * 0.65 + h2_s["score"] * 0.35))
        htf_bias = "BULL" if (htf_comb >= 12 and h1_s["dir"] != "BEAR") else ("BEAR" if (htf_comb <= -12 and h1_s["dir"] != "BULL") else "NEU")

        return jsonify({
            "status": "ok",
            "symbol": symbol,
            "timeframe": timeframe,
            "count": len(finished),
            "candles": finished,
            "day_levels": {"cdh": cdh, "cdl": cdl, "pdh": pdh, "pdl": pdl},
            "htf_flow": {
                "bias": htf_bias,
                "score": htf_comb,
                "htf1": h1_s,
                "htf2": h2_s,
                "label": f"{htf1_k.upper()}:{h1_s['dir']} | {htf2_k.upper()}:{h2_s['dir']}",
            },
        })


@app.route("/api/footprint")
def api_footprint():
    symbol = request.args.get("symbol", "BTCUSDT").upper()
    timeframe = request.args.get("timeframe", "1m").lower()
    if symbol not in SYMBOLS or timeframe not in TIMEFRAMES:
        return jsonify({"status": "error", "message": "Invalid symbol or timeframe"}), 400
    try:
        start = int(request.args.get("start"))
    except (TypeError, ValueError):
        return jsonify({"status": "error", "message": "Provide candle start timestamp"}), 400

    with lock:
        for c in candles[symbol][timeframe]:
            if c["start"] == start:
                return jsonify({"status": "ok", "symbol": symbol, "timeframe": timeframe, "candle": c})
        current = current_candles[symbol][timeframe]
        if current is not None and current["start"] == start:
            return jsonify({"status": "ok", "symbol": symbol, "timeframe": timeframe, "candle": finalize_candle(current)})
    return jsonify({"status": "error", "message": "Candle not found"}), 404


@app.route("/api/snapshot")
def api_snapshot():
    symbol = request.args.get("symbol", "BTCUSDT").upper()
    timeframe = request.args.get("timeframe", "1m").lower()
    if symbol not in SYMBOLS or timeframe not in TIMEFRAMES:
        return jsonify({"status": "error", "message": "Invalid parameters"}), 400
    with lock:
        current = current_candles[symbol][timeframe]
        return jsonify({"status": "ok", "symbol": symbol, "timeframe": timeframe, "current_candle": finalize_candle(current) if current else None})


_oi_proxy_cache = {}


@app.route("/api/oi")
def api_oi():
    symbol = request.args.get("symbol", "BTCUSDT").upper()
    if symbol not in SYMBOLS:
        return jsonify({"error": "Invalid symbol"}), 400

    now_t = time.time()
    cached = _oi_proxy_cache.get(symbol)
    if cached and (now_t - cached["ts"] < 5.0):
        return jsonify(cached["data"])

    coin = symbol.replace("USDT", "")

    # 1. OKX Perpetual
    try:
        r = requests.get(f"https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId={coin}-USDT-SWAP", timeout=3.5)
        if r.status_code == 200:
            arr = r.json().get("data") or []
            if arr and arr[0].get("oiCcy"):
                out = {"symbol": symbol, "openInterest": arr[0]["oiCcy"], "src": "okx"}
                _oi_proxy_cache[symbol] = {"ts": now_t, "data": out}
                return jsonify(out)
    except Exception:
        pass

    # 2. Bitget Futures Fallback
    try:
        r2 = requests.get(f"https://api.bitget.com/api/v2/mix/market/open-interest?symbol={symbol}&productType=USDT-FUTURES", timeout=3.5)
        if r2.status_code == 200:
            lst = r2.json().get("data", {}).get("openInterestList") or []
            if lst and lst[0].get("size"):
                out = {"symbol": symbol, "openInterest": lst[0]["size"], "src": "bitget"}
                _oi_proxy_cache[symbol] = {"ts": now_t, "data": out}
                return jsonify(out)
    except Exception:
        pass

    # 3. Hyperliquid Fallback
    try:
        r3 = requests.post("https://api.hyperliquid.xyz/info", json={"type": "metaAndAssetCtxs"}, timeout=3.5)
        if r3.status_code == 200:
            res = r3.json()
            if isinstance(res, list) and len(res) >= 2:
                universe, ctxs = res[0].get("universe", []), res[1]
                for idx, u in enumerate(universe):
                    if u.get("name") == coin and idx < len(ctxs) and ctxs[idx].get("openInterest"):
                        out = {"symbol": symbol, "openInterest": str(ctxs[idx]["openInterest"]), "src": "hyperliquid"}
                        _oi_proxy_cache[symbol] = {"ts": now_t, "data": out}
                        return jsonify(out)
    except Exception:
        pass

    return jsonify({"error": "OI unavailable"}), 502


@app.route("/api/orderbook")
def api_orderbook():
    symbol = request.args.get("symbol", "BTCUSDT").upper()
    if symbol not in SYMBOLS:
        return jsonify({"status": "error", "message": "Invalid symbol"}), 400
    try:
        limit = max(1, min(int(request.args.get("limit", 500)), 1000))
    except ValueError:
        limit = 500

    c_oi, c_oid = request.args.get("c_oi"), request.args.get("c_oid")
    if c_oi is not None:
        try:
            client_oi_cache[symbol] = {"oi": float(c_oi), "oi_delta": float(c_oid or 0.0), "updated_ms": now_ms()}
        except Exception:
            pass

    with lock:
        state = orderbook[symbol]
        live_px = last_trade.get(symbol, {}).get("price")
        step = PRICE_STEP.get(symbol, 1.0)
        bids = sorted(state["bids"].items(), key=lambda x: float(x[0]), reverse=True)[:limit]
        asks = sorted(state["asks"].items(), key=lambda x: float(x[0]))[:limit]

        raw_list = []
        for px_k, d_obj in list(dom_raw_telemetry[symbol].items()):
            if live_px is None or abs(float(px_k) - float(live_px)) <= step * 60.0:
                raw_list.append({"price": float(px_k), **d_obj})

        ms_snap = dict(ms_engine_state.get(symbol, {}))
        ms_snap.pop("ticks", None)
        cut_3m = now_ms() - 180000

        return jsonify({
            "status": "ok",
            "symbol": symbol,
            "synchronized": state["initialized"],
            "resyncing": state["resyncing"],
            "last_update_id": state["last_update_id"],
            "last_depth_update_id": state["last_depth_update_id"],
            "last_depth_event_time": state["last_depth_event_time"],
            "sequence_errors": state["sequence_errors"],
            "resync_count": state["resync_count"],
            "bid_count": len(state["bids"]),
            "ask_count": len(state["asks"]),
            "bids": [{"price": float(p), "quantity": q} for p, q in bids],
            "asks": [{"price": float(p), "quantity": q} for p, q in asks],
            "dom_raw": raw_list,
            "ms_telemetry": ms_snap,
            "spot_perp": {
                "spot_cvd_5m": spot_flow[symbol]["cvd_5m"],
                "perp_cvd_5m": perp_flow[symbol]["cvd_5m"],
            },
            "liq_3m": {
                "long_usd": round(sum(x["usd"] for x in liq_feed[symbol] if x["ts"] >= cut_3m and x["type"] == "LONG"), 1),
                "short_usd": round(sum(x["usd"] for x in liq_feed[symbol] if x["ts"] >= cut_3m and x["type"] == "SHORT"), 1),
            },
            "client_oi": client_oi_cache.get(symbol),
        })


# ============================================================
# PURE GEMINI AI MENTOR + FOREXFACTORY (IST) + LIVE RSS NEWS
# ============================================================

_news_cache = {"time": 0, "data": [], "events": []}
_gemini_models_cache = {"time": 0, "models": []}


def fetch_live_crypto_news(symbol="BTCUSDT"):
    import xml.etree.ElementTree as ET
    from datetime import datetime, timedelta, timezone

    now = time.time()
    if now - _news_cache["time"] < 60 and (_news_cache["data"] or _news_cache["events"]):
        return _news_cache["data"], _news_cache["events"]

    headlines, upcoming_events = [], []
    headers = {"User-Agent": "Mozilla/5.0"}

    try:
        ff = requests.get("https://nfs.faireconomy.media/ff_calendar_thisweek.json", headers=headers, timeout=3.5)
        if ff.status_code == 200:
            ist_tz = timezone(timedelta(hours=5, minutes=30))
            now_dt = datetime.now(timezone.utc)
            for ev in ff.json():
                if ev.get("country") == "USD" and ev.get("impact") in ("High", "Medium") and ev.get("date"):
                    try:
                        ev_dt = datetime.fromisoformat(ev["date"].replace("Z", "+00:00"))
                        diff_hrs = (ev_dt - now_dt).total_seconds() / 3600.0
                        if -2.0 <= diff_hrs <= 24.0:
                            ist_str = ev_dt.astimezone(ist_tz).strftime("%d %b %I:%M %p IST")
                            tag = "🔴HIGH" if ev.get("impact") == "High" else "🟠MED"
                            fc = f" | Fcst:{ev.get('forecast')}" if ev.get("forecast") else ""
                            upcoming_events.append(f"[{tag} | {ist_str}] {ev.get('title')}{fc}")
                    except Exception:
                        pass
    except Exception:
        pass

    for src_name, rss_url in (
        ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
        ("CoinTelegraph", "https://cointelegraph.com/rss"),
        ("Decrypt", "https://decrypt.co/feed"),
    ):
        try:
            r = requests.get(rss_url, headers=headers, timeout=3.0)
            if r.status_code == 200 and r.text:
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:2]:
                    title = (item.findtext("title") or "").strip()
                    pub = (item.findtext("pubDate") or "").strip()
                    if title:
                        headlines.append(f"[{src_name} | {pub[:16] if pub else 'Live'}] {title}")
        except Exception:
            pass

    try:
        fng_r = requests.get("https://api.alternative.me/fng/?limit=1", timeout=2.5)
        if fng_r.status_code == 200:
            fd = fng_r.json().get("data", [{}])[0]
            headlines.insert(0, f"[FEAR & GREED] {fd.get('value')} ({fd.get('value_classification')})")
    except Exception:
        pass

    if headlines or upcoming_events:
        _news_cache.update({"time": now, "data": headlines, "events": upcoming_events})

    return (
        headlines or ["No major breaking crypto headline right now."],
        upcoming_events or ["Agle 24 ghante me koi High/Medium USD macro event scheduled nahi hai."],
    )


@app.route("/api/ai-mentor", methods=["POST"])
def api_ai_mentor():
    gemini_key = os.environ.get("GEMINI_API_KEY", "").strip().strip('"').strip("'")
    if not gemini_key:
        return jsonify({"status": "error", "message": "Render Environment me GEMINI_API_KEY nahi mili!"}), 400

    data = request.get_json(silent=True) or {}
    symbol = data.get("symbol", "BTCUSDT")
    timeframe = data.get("timeframe", "1m")
    question = (data.get("question") or "").strip()
    engine_data = data.get("engine_data", {})

    live_news, upcoming_events = fetch_live_crypto_news(symbol)
    news_block = "\n".join(live_news[:6])
    events_block = "\n".join(upcoming_events[:6])

    u_state = engine_data.get("unified_state", "BALANCE")
    u_verdict = engine_data.get("unified_verdict", "WAIT")
    u_score = engine_data.get("unified_smooth_score", 0)
    lt = engine_data.get("locked_trend", {})
    fakes = engine_data.get("fake_move_alerts", {})
    pillars = engine_data.get("pillars", {})
    htf = engine_data.get("htf_context", {})
    targets = engine_data.get("targets", {})
    sp_5m = engine_data.get("spot_perp_5m", {})
    liq_3m = engine_data.get("liq_3m_usd", {})
    recent_8 = engine_data.get("recent_8_candles", [])

    candle_lines = "\n".join(
        f"  {c.get('t')} | O:{c.get('o')} H:{c.get('h')} L:{c.get('l')} C:{c.get('c')} | Vol:{c.get('vol')}({c.get('rvol')}x) | Δ:{c.get('delta')} | POC:{c.get('poc')}"
        for c in recent_8
    ) or "  No candles."

    now_ist = time.strftime("%d %b %Y, %I:%M %p IST", time.gmtime(time.time() + 19800))
    q_low = question.lower()
    is_quick_long = "main long trade dekh raha hu" in q_low
    is_quick_short = "main short trade dekh raha hu" in q_low
    is_quick_verify = (not q_low) or ("abhi live sa engine data ke hisab se" in q_low)
    is_quick_btn = is_quick_long or is_quick_short or is_quick_verify

    if is_quick_btn:
        context_block = f"""
BHASHA NIYAM: 100% saaf desi HINGLISH (Roman Hindi) me jawab de.
CURRENT TIME: {now_ist}

RULES:
1. Screen par jo `unified_state` hai wahi orderflow ka sach hai — apna alag signal mat bana!
2. Agar `bull_trap_fake_pump` ya `spot_bull_trap` TRUE hai -> saaf warn kar: "⚠️ BULL TRAP / FAKE PUMP — LONG MAT LE".
3. Agar `short_trap_fake_dump` ya `spot_short_trap` TRUE hai -> saaf warn kar: "⚠️ SHORT TRAP / FAKE DUMP — SHORT MAT LE".
4. UPCOMING NEWS RULE: Agar agle 1-3 ghante me koi 🔴HIGH USD event hai toh trade decision me saaf warn kar.

LIVE V6 ENGINE DATA ({symbol} | {timeframe} | Live Px: {engine_data.get('live_price')}):
- Unified Verdict: {u_state} -> {u_verdict} (Score: {u_score})
- Locked Trend & Origin SL: {json.dumps(lt)}
- Fake Move Alerts: {json.dumps(fakes)}
- Spot vs Perp (5m CVD): {json.dumps(sp_5m)} | Liquidations (3m USD): {json.dumps(liq_3m)}
- Pillars: {json.dumps(pillars)}
- HTF Context: {json.dumps(htf)} | Swing SMT: {engine_data.get('swing_smt')} | Targets: {json.dumps(targets)}

LAST 8 CANDLES:
{candle_lines}

UPCOMING USD MACRO EVENTS (IST):
{events_block}

LIVE CRYPTO NEWS:
{news_block}"""

        if is_quick_long:
            task = "Trader LONG dekh raha hai. 4 chhote Hinglish points me audit de: (1) Verdict: 🟢 LONG CONFIRMED / ⚠️ BULL TRAP / ⚖️ WAIT, (2) 4 Pillars + Spot/Perp + Liq kya bol rahe hain?, (3) Live News & Upcoming USD Events (IST time), (4) Exact Origin SL aur Magnet TP."
        elif is_quick_short:
            task = "Trader SHORT dekh raha hai. 4 chhote Hinglish points me audit de: (1) Verdict: 🔴 SHORT CONFIRMED / ⚠️ SHORT TRAP / ⚖️ WAIT, (2) 4 Pillars + Spot/Perp + Liq kya bol rahe hain?, (3) Live News & Upcoming USD Events (IST time), (4) Exact Origin SL aur Magnet TP."
        else:
            task = "4 chhote, solid Hinglish points me poora audit de: (1) Final Verdict (Real Trend, Fake Trap ya Balance/Wait?), (2) Pillars + Spot/Perp + Liquidations reason, (3) Live News + Upcoming USD Events (IST time), (4) Exact Action Plan (Entry, Origin SL, Magnet TP)."

        prompt = f"Tu ek sharp Institutional V6 Orderflow + Macro News Auditor hai.\n{context_block}\n\nTASK:\n{task}"
    else:
        prompt = f"""Tu ek sharp, practical Crypto Trader & Market Analyst hai.
CURRENT TIME: {now_ist}
- 100% saaf desi Hinglish me seedha user ke sawal ka jawab de (koi zabardasti ka template ya lecture mat thop).
- News/events puche jayein toh niche diye LIVE CRYPTO NEWS aur UPCOMING USD MACRO EVENTS (IST) se exact bata.

USER KA SAWAL: "{question}"

UPCOMING USD MACRO EVENTS (IST):
{events_block}

LIVE CRYPTO NEWS:
{news_block}

LIVE V6 ENGINE SNAPSHOT ({symbol} | {timeframe} | Price: {engine_data.get('live_price')}):
- State: {u_state} ({u_verdict}) | Score: {u_score}
- Spot/Perp 5m: {json.dumps(sp_5m)} | Liq 3m: {json.dumps(liq_3m)} | Traps: {json.dumps(fakes)}
- Pillars: {json.dumps(pillars)} | HTF: {json.dumps(htf)} | SMT: {engine_data.get('swing_smt')}"""

    try:
        g_headers = {"x-goog-api-key": gemini_key, "Content-Type": "application/json"}
        now_t = time.time()
        if now_t - _gemini_models_cache["time"] < 600 and _gemini_models_cache["models"]:
            available_models = _gemini_models_cache["models"]
        else:
            available_models = [
                "models/gemini-2.5-flash-lite",
                "models/gemini-2.0-flash",
                "models/gemini-2.0-flash-lite",
                "models/gemini-2.5-flash",
                "models/gemini-flash-latest",
            ]
            _gemini_models_cache.update({"time": now_t, "models": available_models})

        reply_text, used_model, last_err = None, "", "Unknown error"
        for model_path in available_models:
            try:
                resp = requests.post(
                    f"https://generativelanguage.googleapis.com/v1beta/{model_path}:generateContent",
                    headers=g_headers,
                    json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.2 if not is_quick_btn else 0.1}},
                    timeout=(5.0, 20.0),
                )
                if resp.status_code == 200:
                    cands = resp.json().get("candidates") or []
                    if cands:
                        parts = cands[0].get("content", {}).get("parts") or []
                        txt_parts = [p["text"] for p in parts if isinstance(p, dict) and "text" in p]
                        if txt_parts:
                            used_model = model_path.replace("models/", "")
                            reply_text = "\n".join(txt_parts).strip()
                            break
                    last_err = f"{model_path}: Empty candidates"
                else:
                    last_err = f"{model_path} -> HTTP {resp.status_code}"
            except Exception as ex:
                last_err = f"{model_path} -> {str(ex)[:100]}"

        if not reply_text:
            _gemini_models_cache["time"] = 0
            return jsonify({"status": "error", "message": f"Gemini busy hai ({last_err}). 15 sec baad try kar."}), 500

        if is_quick_btn:
            ev_header = "📅 === UPCOMING USD EVENTS (IST) ===\n" + "\n".join(f"• {e}" for e in upcoming_events[:3])
            news_header = "📰 === LIVE CRYPTO NEWS ===\n" + "\n".join(f"• {h}" for h in live_news[:3])
            final_output = f"{ev_header}\n\n{news_header}\n\n" + "=" * 55 + f"\n\n🏛️ === V6 ORDERFLOW AUDITOR ({used_model}) ===\n{reply_text}"
        else:
            final_output = f"🤖 ({used_model})\n\n{reply_text}"

        return jsonify({"status": "ok", "reply": final_output})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.after_request
def compress_response(response):
    if response.status_code != 200 or len(response.get_data()) < 500:
        return response
    if "gzip" not in request.headers.get("Accept-Encoding", "").lower():
        return response
    response.direct_passthrough = False
    response.set_data(gzip.compress(response.get_data(), compresslevel=5))
    response.headers["Content-Encoding"] = "gzip"
    response.headers["Content-Length"] = len(response.get_data())
    return response


if __name__ == "__main__":
    ensure_collector_started()
    app.run(host="0.0.0.0", port=10000, debug=False)
