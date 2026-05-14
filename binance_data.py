from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Deque, Dict, Iterable, List, Optional, Sequence

import db
from runtime_config import load_config
from tools.test_binance_public_market_coverage import (
    BINANCE_FUTURES_REST_BASE,
    BINANCE_FUTURES_WS_URL,
    STREAM_BOOK_TICKER,
    STREAM_DEPTH,
    STREAM_MARK_PRICE,
    STREAM_TRADE,
    StreamStats,
    build_code_signal_sample,
    normalize_book_ticker_event,
    normalize_depth_event,
    normalize_funding_rows,
    normalize_klines,
    normalize_mark_price_event,
    normalize_open_interest_row,
    normalize_premium_index,
    normalize_trade_event,
    parse_ts,
    round_or_none,
    utc_iso,
)

try:
    import httpx
except ImportError:  # pragma: no cover - optional dependency
    httpx = None  # type: ignore

try:
    import websockets
except ImportError:  # pragma: no cover - optional dependency
    websockets = None  # type: ignore


ROOT_DIR = Path(__file__).resolve().parent
LOGS_DIR = ROOT_DIR / "logs"
LOG_FILE = LOGS_DIR / "binance_data.log"
SERVICE_NAME = "binance_data"
DEFAULT_POLL_INTERVAL = 5
REST_POLL_INTERVAL_SECONDS = 60
RECONNECT_INTERVALS = [1, 3, 5, 10, 30]
HEARTBEAT_TIMEOUT = 45
READY_RATIO_WINDOW_SECONDS = 60
ROLLING_TICKER_BUFFER_SECONDS = 8
ROLLING_DEPTH_BUFFER_SECONDS = 8
ROLLING_TRADE_BUFFER_SECONDS = 8
TICKER_HISTORY_SAMPLE_INTERVAL_SECONDS = 0.25

_WRITER_QUEUE: Optional[asyncio.Queue] = None
_WRITER_TASK: Optional[asyncio.Task] = None
_WRITER_QUEUE_MAX_SIZE = 50000
_WRITER_BATCH_MAX_ITEMS = 500
_WRITER_BATCH_WAIT_SECONDS = 0.02
_WRITER_PENDING_TICKER_LATEST: Dict[str, Dict[str, Any]] = {}
_WRITER_PENDING_OVERFLOW_ROWS: Dict[str, List[Dict[str, Any]]] = {}


def _ensure_dirs() -> None:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)


def _configure_logger() -> logging.Logger:
    _ensure_dirs()
    logger = logging.getLogger(SERVICE_NAME)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
        if os.environ.get("BINANCE_LOG_STDOUT") == "1" or os.environ.get("BG_LOG_STDOUT") == "1":
            stream_handler = logging.StreamHandler()
            stream_handler.setFormatter(formatter)
            logger.addHandler(stream_handler)
    return logger


LOGGER = _configure_logger()


async def _writer_queue_worker() -> None:
    global _WRITER_QUEUE, _WRITER_PENDING_TICKER_LATEST, _WRITER_PENDING_OVERFLOW_ROWS
    if _WRITER_QUEUE is None:
        return
    LOGGER.info("writer_queue_worker_start")
    while True:
        try:
            queue_items: List[tuple[str, List[Dict[str, Any]]]] = []
            dequeued_count = 0
            task_done_count = 0
            stop_requested = False
            try:
                item = await asyncio.wait_for(_WRITER_QUEUE.get(), timeout=_WRITER_BATCH_WAIT_SECONDS)
            except asyncio.TimeoutError:
                item = "timeout"
            if item == "timeout":
                pass
            elif item is None:
                dequeued_count += 1
                _WRITER_QUEUE.task_done()
                task_done_count += 1
                stop_requested = True
            else:
                dequeued_count += 1
                queue_items.append((item[0], list(item[1])))
                while len(queue_items) < _WRITER_BATCH_MAX_ITEMS:
                    try:
                        next_item = _WRITER_QUEUE.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    dequeued_count += 1
                    if next_item is None:
                        _WRITER_QUEUE.task_done()
                        task_done_count += 1
                        stop_requested = True
                        break
                    queue_items.append((next_item[0], list(next_item[1])))

            grouped_rows: Dict[str, List[Dict[str, Any]]] = {}
            latest_by_symbol: Dict[str, Dict[str, Any]] = {}

            def _merge_rows(table: str, rows: Sequence[Dict[str, Any]]) -> None:
                if not rows:
                    return
                if table == "raw_ticker_latest":
                    for row in rows:
                        symbol = str(row.get("symbol") or "")
                        if symbol:
                            latest_by_symbol[symbol] = dict(row)
                    return
                grouped_rows.setdefault(table, []).extend(dict(row) for row in rows)

            for table, rows in queue_items:
                _merge_rows(table, rows)

            overflow_rows = _WRITER_PENDING_OVERFLOW_ROWS
            _WRITER_PENDING_OVERFLOW_ROWS = {}
            for table, rows in overflow_rows.items():
                _merge_rows(table, rows)

            pending_latest = _WRITER_PENDING_TICKER_LATEST
            _WRITER_PENDING_TICKER_LATEST = {}
            _merge_rows("raw_ticker_latest", list(pending_latest.values()))

            if latest_by_symbol:
                grouped_rows["raw_ticker_latest"] = list(latest_by_symbol.values())

            flush_order = (
                "raw_public_trades",
                "raw_orderbook_depth",
                "raw_orderbook_top",
                "raw_ticker",
                "raw_ticker_latest",
            )
            extra_tables = tuple(sorted(table for table in grouped_rows if table not in flush_order))
            for table in flush_order + extra_tables:
                rows = grouped_rows.get(table) or []
                if not rows:
                    continue
                result = await asyncio.to_thread(db.persist_raw, table, rows)
                if not result.get("ok"):
                    LOGGER.error("db_write_failed table=%s err=%s", table, result.get("err"))
                else:
                    LOGGER.info(
                        "db_write table=%s rows=%s sample=%s",
                        table,
                        result.get("rows", 0),
                        _preview_row(table, rows[-1]),
                    )

            if task_done_count < dequeued_count:
                for _ in range(dequeued_count - task_done_count):
                    _WRITER_QUEUE.task_done()

            if stop_requested and not grouped_rows:
                break
            if stop_requested:
                break
        except asyncio.CancelledError:
            LOGGER.info("writer_queue_worker_cancelled")
            break
        except Exception as exc:
            LOGGER.exception("writer_queue_worker_error: %s", exc)
    LOGGER.info("writer_queue_worker_stop")


def _start_writer_queue() -> None:
    global _WRITER_QUEUE, _WRITER_TASK, _WRITER_PENDING_TICKER_LATEST, _WRITER_PENDING_OVERFLOW_ROWS
    if _WRITER_QUEUE is not None or _WRITER_TASK is not None:
        return
    _WRITER_QUEUE = asyncio.Queue(maxsize=_WRITER_QUEUE_MAX_SIZE)
    _WRITER_PENDING_TICKER_LATEST = {}
    _WRITER_PENDING_OVERFLOW_ROWS = {}
    _WRITER_TASK = asyncio.create_task(_writer_queue_worker())


async def _stop_writer_queue() -> None:
    global _WRITER_QUEUE, _WRITER_TASK, _WRITER_PENDING_TICKER_LATEST, _WRITER_PENDING_OVERFLOW_ROWS
    if _WRITER_TASK is None:
        return
    if _WRITER_QUEUE is not None:
        await _WRITER_QUEUE.put(None)
        await _WRITER_QUEUE.join()
    await _WRITER_TASK
    _WRITER_QUEUE = None
    _WRITER_TASK = None
    _WRITER_PENDING_TICKER_LATEST = {}
    _WRITER_PENDING_OVERFLOW_ROWS = {}


def _persist_with_log(table: str, rows: Sequence[Dict[str, Any]]) -> None:
    global _WRITER_QUEUE, _WRITER_PENDING_TICKER_LATEST, _WRITER_PENDING_OVERFLOW_ROWS
    if not rows:
        return
    row_list = [dict(row) for row in rows]
    if _WRITER_QUEUE is None:
        result = db.persist_raw(table, row_list)
        if not result.get("ok"):
            LOGGER.error("db_write_failed table=%s err=%s", table, result.get("err"))
        return
    if table == "raw_ticker_latest":
        for row in row_list:
            symbol = str(row.get("symbol") or "")
            if symbol:
                _WRITER_PENDING_TICKER_LATEST[symbol] = row
        return
    try:
        _WRITER_QUEUE.put_nowait((table, row_list))
    except asyncio.QueueFull:
        if table == "raw_ticker":
            LOGGER.warning("writer_queue_sample_drop table=%s rows=%s", table, len(row_list))
            return
        LOGGER.error("writer_queue_full table=%s rows=%s", table, len(row_list))
        _WRITER_PENDING_OVERFLOW_ROWS.setdefault(table, []).extend(row_list)


def _preview_row(table: str, row: Dict[str, Any]) -> Dict[str, Any]:
    fields = {
        "raw_ticker": ("symbol", "ts", "last", "best_bid", "best_ask", "mark_price", "index_price", "holding_amount"),
        "raw_ticker_latest": ("symbol", "ts", "last", "best_bid", "best_ask", "mark_price", "index_price", "holding_amount"),
        "raw_kline_1m": ("symbol", "ts", "o", "h", "l", "c"),
        "raw_kline_4h": ("symbol", "ts", "o", "h", "l", "c"),
        "raw_funding": ("symbol", "ts", "rate", "next_funding_ts"),
        "raw_oi": ("symbol", "ts", "oi_value", "oi_change"),
        "raw_orderbook_top": ("symbol", "ts", "bid1_px", "ask1_px", "top5_bid_volume", "top5_ask_volume"),
        "raw_orderbook_depth": ("symbol", "ts", "depth_levels"),
        "raw_public_trades": ("trade_id", "symbol", "ts", "price", "size", "side"),
    }.get(table, tuple(row.keys())[:4])
    return {field: row.get(field) for field in fields if row.get(field) is not None}


def _is_valid_public_trade_row(row: Optional[Dict[str, Any]]) -> bool:
    if not row:
        return False
    try:
        price = float(row.get("price") or 0.0)
        size = float(row.get("size") or 0.0)
    except (TypeError, ValueError):
        return False
    return price > 0.0 and size > 0.0


@dataclass(slots=True)
class RuntimeConfig:
    env: str
    symbols: List[str]
    poll_interval_sec: int
    rest_poll_interval_sec: int
    public_ws_url: str
    rest_base_url: str


def load_runtime_config(env_override: Optional[str] = None) -> RuntimeConfig:
    app_config = load_config(env_override=env_override)
    return RuntimeConfig(
        env=app_config.env,
        symbols=list(app_config.symbols or ["BTCUSDT"]),
        poll_interval_sec=max(int(app_config.poll_interval_sec), 1),
        rest_poll_interval_sec=REST_POLL_INTERVAL_SECONDS,
        public_ws_url=BINANCE_FUTURES_WS_URL,
        rest_base_url=BINANCE_FUTURES_REST_BASE,
    )


class BinancePublicDataService:
    def __init__(self, config: RuntimeConfig) -> None:
        self.config = config
        self.app_config = load_config(env_override=config.env)
        self._stop = asyncio.Event()
        self._tasks: List[asyncio.Task] = []
        self.stream_stats: Dict[str, StreamStats] = {
            STREAM_BOOK_TICKER: StreamStats(STREAM_BOOK_TICKER),
            STREAM_DEPTH: StreamStats(STREAM_DEPTH),
            STREAM_TRADE: StreamStats(STREAM_TRADE),
            STREAM_MARK_PRICE: StreamStats(STREAM_MARK_PRICE),
        }
        self.ticker_state: Dict[str, Dict[str, Any]] = {symbol: {"symbol": symbol} for symbol in self.config.symbols}
        self._rolling_ticker_rows: Dict[str, List[Dict[str, Any]]] = {symbol: [] for symbol in self.config.symbols}
        self._rolling_depth_rows: Dict[str, List[Dict[str, Any]]] = {symbol: [] for symbol in self.config.symbols}
        self._rolling_trade_rows: Dict[str, List[Dict[str, Any]]] = {symbol: [] for symbol in self.config.symbols}
        self._recent_trade_anchor_results: Dict[str, Deque[Dict[str, Any]]] = {
            symbol: deque() for symbol in self.config.symbols
        }
        self._last_rest_cycle_at: Optional[str] = None
        self._last_ticker_history_ts: Dict[str, Optional[datetime]] = {
            symbol: None for symbol in self.config.symbols
        }

    def _prune_rows_by_age(self, rows: List[Dict[str, Any]], *, asof_dt: datetime, max_age_sec: float) -> None:
        cutoff_dt = asof_dt - timedelta(seconds=max_age_sec)
        while rows and parse_ts(str(rows[0]["ts"])) < cutoff_dt:
            rows.pop(0)

    def _append_rolling_ticker_row(self, symbol: str, row: Dict[str, Any]) -> None:
        self._rolling_ticker_rows[symbol].append(row)
        self._prune_rows_by_age(
            self._rolling_ticker_rows[symbol],
            asof_dt=parse_ts(str(row["ts"])),
            max_age_sec=max(float(self.app_config.snapshot.ticker_max_age_sec), ROLLING_TICKER_BUFFER_SECONDS),
        )

    def _append_rolling_depth_row(self, symbol: str, row: Dict[str, Any]) -> None:
        self._rolling_depth_rows[symbol].append(row)
        self._prune_rows_by_age(
            self._rolling_depth_rows[symbol],
            asof_dt=parse_ts(str(row["ts"])),
            max_age_sec=max(
                float(self.app_config.code_signal.depth_window_sec),
                float(self.app_config.code_signal.max_depth_age_sec),
                ROLLING_DEPTH_BUFFER_SECONDS,
            ),
        )

    def _append_rolling_trade_row(self, symbol: str, row: Dict[str, Any]) -> None:
        self._rolling_trade_rows[symbol].append(row)
        self._prune_rows_by_age(
            self._rolling_trade_rows[symbol],
            asof_dt=parse_ts(str(row["ts"])),
            max_age_sec=max(float(self.app_config.code_signal.trade_window_sec), ROLLING_TRADE_BUFFER_SECONDS),
        )

    def _record_trade_anchor_readiness(self, symbol: str, trade_row: Dict[str, Any]) -> None:
        anchor_dt = parse_ts(str(trade_row["ts"]))
        ticker_rows = [row for row in self._rolling_ticker_rows[symbol] if parse_ts(str(row["ts"])) <= anchor_dt]
        depth_rows = [row for row in self._rolling_depth_rows[symbol] if parse_ts(str(row["ts"])) <= anchor_dt]
        trade_rows = [row for row in self._rolling_trade_rows[symbol] if parse_ts(str(row["ts"])) <= anchor_dt]
        sample = build_code_signal_sample(
            anchor_trade=trade_row,
            trades=trade_rows,
            depth_rows=depth_rows,
            ticker_rows=ticker_rows,
            config=self.app_config,
        )
        result = {
            "ts": trade_row["ts"],
            "ready": bool(sample.get("ready")),
            "reasons": list(sample.get("reasons") or []),
        }
        recent = self._recent_trade_anchor_results[symbol]
        recent.append(result)
        cutoff_dt = anchor_dt - timedelta(seconds=READY_RATIO_WINDOW_SECONDS)
        while recent and parse_ts(str(recent[0]["ts"])) < cutoff_dt:
            recent.popleft()

    def _recent_readiness_summary(self, symbol: str) -> Dict[str, Any]:
        recent = self._recent_trade_anchor_results[symbol]
        total = len(recent)
        ready = sum(1 for item in recent if item.get("ready"))
        reasons: Dict[str, int] = {}
        for item in recent:
            if item.get("ready"):
                continue
            for reason in item.get("reasons") or []:
                reasons[reason] = reasons.get(reason, 0) + 1
        return {
            "trade_anchor_count": total,
            "ready_anchor_count": ready,
            "ready_ratio": round_or_none((ready / total) if total else 0.0, 6),
            "failure_reasons": reasons,
        }

    def _emit_ticker_row(self, symbol: str, ts: str, *, source: str) -> None:
        state = self.ticker_state[symbol]
        row = {
            "symbol": symbol,
            "ts": ts,
            "last": state.get("last"),
            "best_bid": state.get("best_bid"),
            "best_ask": state.get("best_ask"),
            "mark_price": state.get("mark_price"),
            "index_price": state.get("index_price"),
            "holding_amount": state.get("holding_amount"),
            "funding_rate": state.get("funding_rate"),
            "source": source,
        }
        _persist_with_log("raw_ticker_latest", [row])
        anchor_dt = parse_ts(str(ts))
        last_history_ts = self._last_ticker_history_ts.get(symbol)
        should_persist_history = (
            last_history_ts is None
            or anchor_dt == last_history_ts
            or anchor_dt >= last_history_ts + timedelta(seconds=TICKER_HISTORY_SAMPLE_INTERVAL_SECONDS)
        )
        if should_persist_history:
            _persist_with_log("raw_ticker", [row])
            if last_history_ts is None or anchor_dt >= last_history_ts:
                self._last_ticker_history_ts[symbol] = anchor_dt
        self._append_rolling_ticker_row(symbol, row)

    async def run(self) -> None:
        if httpx is None:
            raise ImportError("httpx is required for Binance REST ingestion. Install httpx to enable binance_data.")
        if websockets is None:
            raise ImportError("websockets is required for Binance WS ingestion. Install websockets to enable binance_data.")
        LOGGER.info(
            "service_start env=%s symbols=%s public_ws=%s rest_base=%s",
            self.config.env,
            self.config.symbols,
            self.config.public_ws_url,
            self.config.rest_base_url,
        )
        _start_writer_queue()
        await self._run_rest_cycle_with_guard(phase="startup")
        self._tasks.append(asyncio.create_task(self._rest_poller()))
        self._tasks.append(asyncio.create_task(self._health_reporter()))
        self._tasks.append(asyncio.create_task(self._ws_loop()))
        try:
            await self._stop.wait()
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        LOGGER.info("service_stop")
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()
        await _stop_writer_queue()

    async def _rest_poller(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(self.config.rest_poll_interval_sec)
            if self._stop.is_set():
                break
            await self._run_rest_cycle_with_guard(phase="poll")

    async def _run_rest_cycle_with_guard(self, *, phase: str) -> None:
        try:
            await self._run_rest_cycle()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOGGER.warning("rest_poll_failed phase=%s err=%s", phase, exc)

    async def _run_rest_cycle(self) -> None:
        async with httpx.AsyncClient(base_url=self.config.rest_base_url, timeout=10.0) as client:
            for symbol in self.config.symbols:
                await self._run_symbol_rest_cycle(client, symbol)
        self._last_rest_cycle_at = utc_iso()
        LOGGER.info("rest_poll_complete symbols=%s", self.config.symbols)

    async def _run_symbol_rest_cycle(self, client: Any, symbol: str) -> None:
        async def fetch_json(path: str, params: Dict[str, Any]) -> Any:
            response = await client.get(path, params=params)
            response.raise_for_status()
            return response.json()

        premium_index, open_interest, funding_rows, klines_1m, klines_4h = await asyncio.gather(
            fetch_json("/fapi/v1/premiumIndex", {"symbol": symbol}),
            fetch_json("/fapi/v1/openInterest", {"symbol": symbol}),
            fetch_json("/fapi/v1/fundingRate", {"symbol": symbol, "limit": 3}),
            fetch_json("/fapi/v1/klines", {"symbol": symbol, "interval": "1m", "limit": 200}),
            fetch_json("/fapi/v1/klines", {"symbol": symbol, "interval": "4h", "limit": 50}),
        )

        next_funding_ts = None
        if premium_index:
            premium_row = normalize_premium_index(symbol, premium_index)
            state = self.ticker_state[symbol]
            state["mark_price"] = premium_row.get("mark_price")
            state["index_price"] = premium_row.get("index_price")
            state["funding_rate"] = premium_row.get("funding_rate")
            next_funding_ts = premium_row.get("next_funding_ts")
            self._emit_ticker_row(symbol, premium_row["ts"], source="binance_rest")

        previous_oi = db.fetch_recent_raw("raw_oi", symbol, 1).get("rows", [])
        previous_row = previous_oi[0] if previous_oi else None
        if open_interest:
            oi_row = normalize_open_interest_row(symbol, open_interest, previous_row=previous_row)
            _persist_with_log("raw_oi", [oi_row])
            self.ticker_state[symbol]["holding_amount"] = oi_row.get("oi_value")
            self._emit_ticker_row(symbol, oi_row["ts"], source="binance_rest")

        if isinstance(funding_rows, list):
            normalized_funding = normalize_funding_rows(symbol, funding_rows, default_next_funding_ts=next_funding_ts)
            if normalized_funding:
                _persist_with_log("raw_funding", normalized_funding)
                latest_rate = normalized_funding[-1].get("rate")
                if latest_rate is not None:
                    self.ticker_state[symbol]["funding_rate"] = latest_rate
                    self._emit_ticker_row(symbol, normalized_funding[-1]["ts"], source="binance_rest")

        if isinstance(klines_1m, list):
            rows_1m = normalize_klines(symbol, klines_1m, interval="1m", source="binance_rest")
            if rows_1m:
                _persist_with_log("raw_kline_1m", rows_1m)
        if isinstance(klines_4h, list):
            rows_4h = normalize_klines(symbol, klines_4h, interval="4h", source="binance_rest")
            if rows_4h:
                _persist_with_log("raw_kline_4h", rows_4h)

    async def _ws_loop(self) -> None:
        stream_names: List[str] = []
        for symbol in self.config.symbols:
            symbol_lower = symbol.lower()
            stream_names.extend(
                [
                    f"{symbol_lower}@bookTicker",
                    f"{symbol_lower}@depth20@100ms",
                    f"{symbol_lower}@trade",
                    f"{symbol_lower}@markPrice@1s",
                ]
            )
        url = f"{self.config.public_ws_url}?streams={'/'.join(stream_names)}"
        reconnect_index = 0
        while not self._stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                    LOGGER.info("ws_connected url=%s", url)
                    reconnect_index = 0
                    while not self._stop.is_set():
                        message = await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_TIMEOUT)
                        await self._handle_ws_message(message)
            except asyncio.TimeoutError:
                LOGGER.warning("ws_recv_timeout timeout=%ss", HEARTBEAT_TIMEOUT)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("ws_loop_error err=%s", exc)
            delay = RECONNECT_INTERVALS[min(reconnect_index, len(RECONNECT_INTERVALS) - 1)]
            reconnect_index += 1
            if self._stop.is_set():
                break
            await asyncio.sleep(delay)

    async def _handle_ws_message(self, message: str) -> None:
        payload = json.loads(message)
        stream = str(payload.get("stream") or "")
        data = payload.get("data") or {}
        now_epoch = time.time()
        stream_symbol = str((data.get("s") or "")).upper()
        if stream.endswith("@bookTicker") and stream_symbol in self.ticker_state:
            ts = str(normalize_book_ticker_event(stream_symbol, data)["ts"])
            self.stream_stats[STREAM_BOOK_TICKER].record(local_epoch=now_epoch, message_ts=ts, stall_threshold_sec=2.0)
            ticker_update = normalize_book_ticker_event(stream_symbol, data)
            self.ticker_state[stream_symbol]["best_bid"] = ticker_update.get("best_bid")
            self.ticker_state[stream_symbol]["best_ask"] = ticker_update.get("best_ask")
            self._emit_ticker_row(stream_symbol, ticker_update["ts"], source="binance_ws")
            return
        if "@depth" in stream and stream_symbol in self.ticker_state:
            depth_update_ts = data.get("T") or data.get("E") or int(now_epoch * 1000)
            self.stream_stats[STREAM_DEPTH].record(
                local_epoch=now_epoch,
                message_ts=datetime.fromtimestamp(float(depth_update_ts) / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
                stall_threshold_sec=2.0,
            )
            top_row, depth_row = normalize_depth_event(stream_symbol, data, 20)
            _persist_with_log("raw_orderbook_top", [top_row])
            _persist_with_log("raw_orderbook_depth", [depth_row])
            self._append_rolling_depth_row(stream_symbol, depth_row)
            if top_row.get("bid1_px") is not None:
                self.ticker_state[stream_symbol]["best_bid"] = top_row.get("bid1_px")
            if top_row.get("ask1_px") is not None:
                self.ticker_state[stream_symbol]["best_ask"] = top_row.get("ask1_px")
            self._emit_ticker_row(stream_symbol, top_row["ts"], source="binance_ws")
            return
        if stream.endswith("@trade") and stream_symbol in self.ticker_state:
            trade_ts = datetime.fromtimestamp(
                float(data.get("T") or data.get("E") or int(now_epoch * 1000)) / 1000.0,
                tz=timezone.utc,
            ).isoformat().replace("+00:00", "Z")
            self.stream_stats[STREAM_TRADE].record(local_epoch=now_epoch, message_ts=trade_ts, stall_threshold_sec=2.0)
            trade_row = normalize_trade_event(stream_symbol, data)
            if not _is_valid_public_trade_row(trade_row):
                LOGGER.warning(
                    "skip_invalid_trade_event stream=%s symbol=%s ts=%s keys=%s normalized=%s",
                    stream,
                    stream_symbol,
                    trade_ts,
                    sorted(data.keys()),
                    trade_row,
                )
                return
            _persist_with_log("raw_public_trades", [trade_row])
            self._append_rolling_trade_row(stream_symbol, trade_row)
            if trade_row.get("price") is not None:
                self.ticker_state[stream_symbol]["last"] = trade_row.get("price")
                self._emit_ticker_row(stream_symbol, trade_row["ts"], source="binance_ws")
            self._record_trade_anchor_readiness(stream_symbol, trade_row)
            return
        if "@markPrice" in stream and stream_symbol in self.ticker_state:
            market_row = normalize_mark_price_event(stream_symbol, data)
            self.stream_stats[STREAM_MARK_PRICE].record(local_epoch=now_epoch, message_ts=market_row["ts"], stall_threshold_sec=2.0)
            self.ticker_state[stream_symbol]["mark_price"] = market_row.get("mark_price")
            self.ticker_state[stream_symbol]["index_price"] = market_row.get("index_price")
            self.ticker_state[stream_symbol]["funding_rate"] = market_row.get("funding_rate")
            self._emit_ticker_row(stream_symbol, market_row["ts"], source="binance_ws")

    async def _health_reporter(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(self.config.poll_interval_sec)
            now = datetime.now(timezone.utc)
            for symbol in self.config.symbols:
                readiness = self._recent_readiness_summary(symbol)
                latest_ticker = db.get_latest_runtime_ticker(symbol)
                latest_ticker_row = latest_ticker.get("row") if latest_ticker.get("ok") else None
                ticker_age = None
                if latest_ticker_row and latest_ticker_row.get("ts"):
                    ticker_age = round((now - parse_ts(str(latest_ticker_row["ts"]))).total_seconds(), 6)
                trade_age = self._age_from_stats(self.stream_stats[STREAM_TRADE], now)
                depth_age = self._age_from_stats(self.stream_stats[STREAM_DEPTH], now)
                mark_age = self._age_from_stats(self.stream_stats[STREAM_MARK_PRICE], now)
                LOGGER.info(
                    "health symbol=%s rest_cycle=%s ticker_age=%s trade_age=%s depth_age=%s mark_age=%s "
                    "trade_anchors_60s=%s ready_60s=%s ready_ratio_60s=%s "
                    "bookTicker_msgs=%s depth_msgs=%s trade_msgs=%s markPrice_msgs=%s",
                    symbol,
                    self._last_rest_cycle_at,
                    ticker_age,
                    trade_age,
                    depth_age,
                    mark_age,
                    readiness["trade_anchor_count"],
                    readiness["ready_anchor_count"],
                    readiness["ready_ratio"],
                    self.stream_stats[STREAM_BOOK_TICKER].messages,
                    self.stream_stats[STREAM_DEPTH].messages,
                    self.stream_stats[STREAM_TRADE].messages,
                    self.stream_stats[STREAM_MARK_PRICE].messages,
                )

    def _age_from_stats(self, stats: StreamStats, now: datetime) -> Optional[float]:
        if not stats.last_message_ts:
            return None
        return round((now - parse_ts(stats.last_message_ts)).total_seconds(), 6)


async def _run_async(env: Optional[str], symbols: Optional[List[str]], poll_interval_sec: Optional[int]) -> None:
    config = load_runtime_config(env_override=env)
    if symbols:
        config.symbols = [str(item).upper() for item in symbols]
    if poll_interval_sec:
        config.poll_interval_sec = max(int(poll_interval_sec), 1)
    service = BinancePublicDataService(config)
    await service.run()


def run(
    env: Optional[str] = None,
    symbols: Optional[List[str]] = None,
    poll_interval_sec: Optional[int] = None,
) -> None:
    asyncio.run(_run_async(env, symbols, poll_interval_sec))


__all__ = ["run", "load_runtime_config", "BinancePublicDataService", "RuntimeConfig"]
