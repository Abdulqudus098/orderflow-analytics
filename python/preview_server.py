#!/usr/bin/env python3
"""
Zero-dependency Python 3.9+ preview server for OrderFlow Analytics.
Uses only the Python standard library (asyncio + RFC 6455 WebSocket) so you can
run the live web dashboard immediately without installing Rust or pip packages.
"""

import argparse
import asyncio
import base64
from collections import deque
import hashlib
import json
import math
from pathlib import Path
import random
import struct
import time

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class OrderBook:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bids = {}
        self.asks = {}
        self.sequence_gaps = 0
        self.crossed_count = 0

    def apply_snapshot(self, bids, asks):
        self.bids = {round(p, 2): q for p, q in bids if q > 0}
        self.asks = {round(p, 2): q for p, q in asks if q > 0}

    def best_bid(self):
        if not self.bids:
            return None
        p = max(self.bids)
        return p, self.bids[p]

    def best_ask(self):
        if not self.asks:
            return None
        p = min(self.asks)
        return p, self.asks[p]

    def top_levels(self, depth=10):
        bids = [{"price": p, "size": self.bids[p]} for p in sorted(self.bids, reverse=True)[:depth]]
        asks = [{"price": p, "size": self.asks[p]} for p in sorted(self.asks)[:depth]]
        return bids, asks

    def obi(self, depth: int) -> float:
        b_vol = sum(self.bids[p] for p in sorted(self.bids, reverse=True)[:depth])
        a_vol = sum(self.asks[p] for p in sorted(self.asks)[:depth])
        tot = b_vol + a_vol
        return (b_vol - a_vol) / tot if tot > 0 else 0.0


class SignalEngine:
    def __init__(self):
        self.prev_bid = None
        self.prev_ask = None
        self.ofi_win = deque(maxlen=50)
        self.trade_win = deque(maxlen=100)
        self.vpin_bucket_vol = 2.0
        self.vpin_curr_buy = 0.0
        self.vpin_curr_sell = 0.0
        self.vpin_buckets = deque(maxlen=20)
        self.prev_mid = None
        self.sq_ret_win = deque(maxlen=100)

    def on_trade(self, side: str, size: float):
        self.trade_win.append((side, size))
        rem = size
        while rem > 0:
            space = max(0.0, self.vpin_bucket_vol - (self.vpin_curr_buy + self.vpin_curr_sell))
            take = min(rem, space)
            if side == "buy":
                self.vpin_curr_buy += take
            else:
                self.vpin_curr_sell += take
            rem -= take
            if self.vpin_curr_buy + self.vpin_curr_sell >= self.vpin_bucket_vol - 1e-12:
                imb = abs(self.vpin_curr_buy - self.vpin_curr_sell) / self.vpin_bucket_vol
                self.vpin_buckets.append(imb)
                self.vpin_curr_buy = 0.0
                self.vpin_curr_sell = 0.0

    def on_book_update(self, book: OrderBook, ts_ms: int, lat_us: float):
        bb = book.best_bid()
        ba = book.best_ask()
        if not bb or not ba or bb[0] >= ba[0]:
            return None
        bp, bq = bb
        ap, aq = ba
        mid = 0.5 * (bp + ap)
        micro = (bp * aq + ap * bq) / (bq + aq) if (bq + aq) > 0 else mid
        spread_bps = ((ap - bp) / mid) * 10_000.0

        if self.prev_bid and self.prev_ask:
            pbp, pbq = self.prev_bid
            pap, paq = self.prev_ask
            dw = bq if bp > pbp else (bq - pbq if bp == pbp else -pbq)
            dv = aq if ap < pap else (aq - paq if ap == pap else -paq)
            self.ofi_win.append(dw - dv)
        self.prev_bid = (bp, bq)
        self.prev_ask = (ap, aq)

        if self.prev_mid and self.prev_mid > 0:
            r = math.log(mid / self.prev_mid)
            self.sq_ret_win.append(r * r)
        self.prev_mid = mid

        buy_vol = sum(sz for s, sz in self.trade_win if s == "buy")
        sell_vol = sum(sz for s, sz in self.trade_win if s == "sell")
        tfi = (buy_vol - sell_vol) / (buy_vol + sell_vol) if (buy_vol + sell_vol) > 0 else 0.0

        if self.vpin_buckets:
            vpin = sum(self.vpin_buckets) / len(self.vpin_buckets)
        else:
            filled = self.vpin_curr_buy + self.vpin_curr_sell
            vpin = abs(self.vpin_curr_buy - self.vpin_curr_sell) / filled if filled > 0 else 0.0

        return {
            "timestamp_ms": ts_ms,
            "symbol": book.symbol,
            "best_bid": bp,
            "best_ask": ap,
            "best_bid_size": bq,
            "best_ask_size": aq,
            "mid_price": mid,
            "micro_price": micro,
            "spread_bps": spread_bps,
            "obi_l1": book.obi(1),
            "obi_l5": book.obi(5),
            "obi_l10": book.obi(10),
            "ofi": sum(self.ofi_win),
            "tfi": tfi,
            "vpin": min(1.0, max(0.0, vpin)),
            "realized_vol_bps": math.sqrt(sum(self.sq_ret_win)) * 10_000.0,
            "tick_to_signal_us": lat_us,
        }


class MicrostructureStrategy:
    def __init__(self):
        self.obi_threshold = 0.28
        self.vpin_cutoff = 0.68
        self.max_inventory = 0.05
        self.order_size = 0.01
        self.fee_bps = 0.5
        self.inventory = 0.0
        self.avg_entry_price = 0.0
        self.realized_pnl_usd = 0.0
        self.peak_pnl_usd = 0.0
        self.max_drawdown_usd = 0.0
        self.trades = 0
        self.winning_trades = 0
        self.vpin_blocks = 0
        self.last_trade_ms = 0
        self.cooldown_ms = 400

    def _fill(self, qty: float, price: float, ts_ms: int):
        if abs(qty) < 1e-12:
            return
        fee = abs(qty) * price * (self.fee_bps / 10_000.0)
        self.realized_pnl_usd -= fee
        self.last_trade_ms = ts_ms
        if abs(self.inventory) > 1e-12 and (self.inventory > 0) != (qty > 0):
            close_qty = min(abs(self.inventory), abs(qty))
            sign = 1.0 if self.inventory > 0 else -1.0
            trade_pnl = close_qty * (price - self.avg_entry_price) * sign
            self.realized_pnl_usd += trade_pnl
            self.trades += 1
            if trade_pnl > fee:
                self.winning_trades += 1
            new_inv = self.inventory + qty
            if abs(new_inv) < 1e-12:
                self.inventory = 0.0
                self.avg_entry_price = 0.0
            elif (new_inv > 0) != (self.inventory > 0):
                self.inventory = new_inv
                self.avg_entry_price = price
            else:
                self.inventory = new_inv
        else:
            prev_notional = abs(self.inventory) * self.avg_entry_price
            self.inventory += qty
            self.avg_entry_price = (prev_notional + abs(qty) * price) / abs(self.inventory)

    def on_signal(self, snap: dict) -> dict:
        vpin_gated = snap["vpin"] >= self.vpin_cutoff
        composite = 0.65 * snap["obi_l5"] + 0.35 * math.tanh(snap["ofi"] / 10.0)
        ts_ms = snap["timestamp_ms"]

        if ts_ms - self.last_trade_ms >= self.cooldown_ms:
            if vpin_gated:
                if abs(composite) >= self.obi_threshold:
                    self.vpin_blocks += 1
                if self.inventory > 1e-9:
                    self._fill(-self.inventory, snap["best_bid"], ts_ms)
                elif self.inventory < -1e-9:
                    self._fill(-self.inventory, snap["best_ask"], ts_ms)
            elif composite >= self.obi_threshold and self.inventory + self.order_size <= self.max_inventory + 1e-9:
                self._fill(self.order_size, snap["best_ask"], ts_ms)
            elif composite <= -self.obi_threshold and self.inventory - self.order_size >= -self.max_inventory - 1e-9:
                self._fill(-self.order_size, snap["best_bid"], ts_ms)

        unrealized = self.inventory * (snap["mid_price"] - self.avg_entry_price) if abs(self.inventory) > 1e-9 else 0.0
        total_pnl = self.realized_pnl_usd + unrealized
        self.peak_pnl_usd = max(self.peak_pnl_usd, total_pnl)
        self.max_drawdown_usd = max(self.max_drawdown_usd, self.peak_pnl_usd - total_pnl)
        return {
            "inventory": self.inventory,
            "avg_entry_price": self.avg_entry_price,
            "realized_pnl_usd": self.realized_pnl_usd,
            "unrealized_pnl_usd": unrealized,
            "total_pnl_usd": total_pnl,
            "max_drawdown_usd": self.max_drawdown_usd,
            "trades": self.trades,
            "win_rate": (self.winning_trades / self.trades) if self.trades > 0 else 0.0,
            "vpin_gated": vpin_gated,
            "vpin_blocks": self.vpin_blocks,
        }


def encode_ws_text(text: str) -> bytes:
    payload = text.encode("utf-8")
    n = len(payload)
    if n < 126:
        header = bytes([0x81, n])
    elif n < 65536:
        header = struct.pack("!BBH", 0x81, 126, n)
    else:
        header = struct.pack("!BBQ", 0x81, 127, n)
    return header + payload


class PreviewServer:
    def __init__(self, web_dir: Path, symbol: str, interval_ms: int):
        self.web_dir = web_dir
        self.symbol = symbol
        self.interval_s = max(0.05, interval_ms / 1000.0)
        self.clients = set()
        self.latest_json = None

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
        except Exception:
            writer.close()
            return

        lines = raw.decode("utf-8", errors="ignore").split("\r\n")
        if not lines:
            writer.close()
            return
        parts = lines[0].split(" ")
        path = parts[1] if len(parts) >= 2 else "/"
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
            key = headers.get("sec-websocket-key", "")
            accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
            resp = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            writer.write(resp.encode())
            await writer.drain()
            self.clients.add(writer)
            if self.latest_json:
                writer.write(encode_ws_text(self.latest_json))
                await writer.drain()
            try:
                while True:
                    data = await reader.read(1024)
                    if not data:
                        break
            except Exception:
                pass
            finally:
                self.clients.discard(writer)
                writer.close()
            return

        if path == "/api/latest":
            body = (self.latest_json or "null").encode("utf-8")
            self._send_http(writer, "200 OK", "application/json", body)
        elif path in ("/", "/index.html"):
            html = (self.web_dir / "index.html").read_bytes()
            self._send_http(writer, "200 OK", "text/html; charset=utf-8", html)
        else:
            self._send_http(writer, "404 Not Found", "text/plain", b"Not Found")
        await writer.drain()
        writer.close()

    @staticmethod
    def _send_http(writer, status: str, content_type: str, body: bytes):
        header = (
            f"HTTP/1.1 {status}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        )
        writer.write(header.encode() + body)

    async def run_feed(self):
        rng = random.Random(42)
        book = OrderBook(self.symbol)
        signals = SignalEngine()
        strategy = MicrostructureStrategy()
        mid = 95_000.0
        tick = 0.5
        alpha = 0.0
        trade_id = 0
        recent_trades = deque(maxlen=25)
        lat_win = deque(maxlen=500)
        start = time.monotonic()
        msgs = 0
        l2_count = 0
        trade_count = 0

        while True:
            t0 = time.perf_counter_ns()
            shock = rng.uniform(-0.9, 0.9) if rng.random() < 0.03 else rng.uniform(-0.18, 0.18)
            alpha = max(-1.0, min(1.0, 0.94 * alpha + shock))
            mid = max(1_000.0, mid + alpha * 0.45 + rng.uniform(-0.55, 0.55))

            best_bid = math.floor((mid - tick * 0.5) / tick) * tick
            best_ask = best_bid + tick
            bids, asks = [], []
            for lvl in range(15):
                bp = best_bid - lvl * tick
                ap = best_ask + lvl * tick
                base = 0.6 + lvl * 0.25
                b_tilt = max(0.2, min(2.5, 1.0 + 0.65 * alpha))
                a_tilt = max(0.2, min(2.5, 1.0 - 0.65 * alpha))
                bids.append((bp, round(max(0.02, base * b_tilt * rng.uniform(0.5, 1.6)), 3)))
                asks.append((ap, round(max(0.02, base * a_tilt * rng.uniform(0.5, 1.6)), 3)))

            book.apply_snapshot(bids, asks)
            msgs += 1
            l2_count += 1
            ts_ms = int(time.time() * 1000)

            if rng.random() < 0.65:
                trade_id += 1
                side = "buy" if rng.random() < max(0.1, min(0.9, 0.5 + 0.35 * alpha)) else "sell"
                t_price = best_ask if side == "buy" else best_bid
                t_size = round(rng.uniform(0.02, 0.85) * (1.0 + abs(alpha)), 4)
                signals.on_trade(side, t_size)
                recent_trades.appendleft({
                    "timestamp_ms": ts_ms,
                    "trade_id": trade_id,
                    "side": side,
                    "price": t_price,
                    "size": t_size,
                })
                msgs += 1
                trade_count += 1

            lat_us = (time.perf_counter_ns() - t0) / 1000.0
            lat_win.append(lat_us)
            snap = signals.on_book_update(book, ts_ms, lat_us)
            if snap:
                strat_stats = strategy.on_signal(snap)
                s_lat = sorted(lat_win)
                n = len(s_lat)
                pct = lambda p: s_lat[min(n - 1, round(p * (n - 1)))]
                top_bids, top_asks = book.top_levels(10)
                elapsed = max(1e-3, time.monotonic() - start)
                payload = {
                    "signal": snap,
                    "bids": top_bids,
                    "asks": top_asks,
                    "recent_trades": list(recent_trades),
                    "latency": {
                        "samples": n,
                        "p50_us": pct(0.50),
                        "p95_us": pct(0.95),
                        "p99_us": pct(0.99),
                        "max_us": s_lat[-1],
                        "mean_us": sum(s_lat) / n,
                    },
                    "health": {
                        "mode": "python-preview",
                        "connected": True,
                        "messages_processed": msgs,
                        "l2_updates": l2_count,
                        "trades": trade_count,
                        "sequence_gaps": 0,
                        "reconnects": 0,
                        "crossed_books": 0,
                        "msgs_per_sec": msgs / elapsed,
                    },
                    "strategy": strat_stats,
                }
                self.latest_json = json.dumps(payload)
                frame = encode_ws_text(self.latest_json)
                dead = []
                for w in list(self.clients):
                    try:
                        w.write(frame)
                        await w.drain()
                    except Exception:
                        dead.append(w)
                for w in dead:
                    self.clients.discard(w)

            await asyncio.sleep(self.interval_s)


async def main():
    parser = argparse.ArgumentParser(description="Zero-dependency preview server for OrderFlow Analytics")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--symbol", type=str, default="BTC-USD")
    parser.add_argument("--interval-ms", type=int, default=150)
    parser.add_argument("--web-dir", type=Path, default=Path(__file__).resolve().parent.parent / "web")
    args = parser.parse_args()

    srv = PreviewServer(args.web_dir, args.symbol, args.interval_ms)
    server = await asyncio.start_server(srv.handle_client, "127.0.0.1", args.port)
    print(f"OrderFlow Preview Dashboard running at http://127.0.0.1:{args.port} ({args.symbol})", flush=True)
    await asyncio.gather(server.serve_forever(), srv.run_feed())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
