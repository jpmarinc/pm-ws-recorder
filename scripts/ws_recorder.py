#!/usr/bin/env python3
"""Recorder WS: libro CLOB de Polymarket + top-of-book de Binance, timestamps locales.

Objetivo: medir el lag de repreciacion del CLOB vs Binance y el spread real por
minuto de ventana, para netear los favoritos tardios y el edge de velocidad.

Feeds:
- Binance: wss combined stream, bookTicker de BTC/ETH/SOL/XRP USDT. Se escribe
  solo cuando cambia el mid (throttle) con recv_ns local.
- Polymarket CLOB: wss market channel. Cada ventana 5m es un mercado nuevo ->
  descubrimiento via Gamma API ~40s antes de cada boundary y una conexion WS
  por ventana suscrita a los tokens UP de los 4 activos. Se graban eventos
  book / price_change / last_trade_price con recv_ns local.

Salida: data/ws/<feed>_<YYYYMMDD_HH>.jsonl (rotacion horaria), log en logs/.
Ventana de operacion: START..END (abajo). Antes de START duerme; despues de
END sale con codigo 0 (launchd con SuccessfulExit=false no lo reinicia).
Modo --smoke: corre 60s ahora, imprime conteos y sale (validacion).
"""
import asyncio
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(os.environ.get("DATA_DIR", ROOT / "data" / "ws"))
LOGS = ROOT / "logs"


def _env_ts(name: str, default: datetime) -> datetime:
    v = os.environ.get(name)
    return datetime.fromisoformat(v).astimezone(timezone.utc) if v else default


# Ventana de grabacion (hora Santiago = UTC-4 en agosto/septiembre).
# Overrideable con START_UTC / END_UTC (ISO-8601). Con DURATION_MIN (GitHub
# Actions) se graba desde YA por esa cantidad de minutos, con END_UTC como tope.
START = _env_ts("START_UTC", datetime(2026, 8, 27, 14, 0, tzinfo=timezone.utc))
END = _env_ts("END_UTC", datetime(2026, 9, 2, 14, 0, tzinfo=timezone.utc))
if os.environ.get("DURATION_MIN"):
    from datetime import timedelta
    START = datetime.now(timezone.utc)
    END = min(END, START + timedelta(minutes=int(os.environ["DURATION_MIN"])))

ASSETS = {"BTC": "btcusdt", "ETH": "ethusdt", "SOL": "solusdt", "XRP": "xrpusdt"}
SLUG = {"BTC": "btc-updown-5m", "ETH": "eth-updown-5m",
        "SOL": "sol-updown-5m", "XRP": "xrp-updown-5m"}
BINANCE_WS = ("wss://stream.binance.com:9443/stream?streams="
              + "/".join(f"{s}@bookTicker" for s in ASSETS.values()))
CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
HEADERS = {"User-Agent": "curl/8.7.1", "Accept": "application/json"}

SMOKE = "--smoke" in sys.argv
counters = {"binance": 0, "clob": 0}


def log(msg: str):
    line = f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}"
    print(line, flush=True)


class HourlyWriter:
    def __init__(self, feed: str):
        self.feed, self._fh, self._hour = feed, None, None

    def write(self, obj: dict):
        hour = time.strftime("%Y%m%d_%H", time.gmtime())
        if hour != self._hour:
            if self._fh:
                self._fh.close()
            OUT.mkdir(parents=True, exist_ok=True)
            self._fh = open(OUT / f"{self.feed}_{hour}.jsonl", "a")
            self._hour = hour
        self._fh.write(json.dumps(obj, separators=(",", ":")) + "\n")

    def flush(self):
        if self._fh:
            self._fh.flush()


def gamma_up_token(asset: str, window_ts: int):
    url = f"https://gamma-api.polymarket.com/events?slug={SLUG[asset]}-{window_ts}"
    req = urllib.request.Request(url, headers=HEADERS)
    for _ in range(3):
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                ev = json.load(r)
            if ev:
                return json.loads(ev[0]["markets"][0]["clobTokenIds"])[0]
            return None
        except Exception:
            time.sleep(1)
    return None


async def binance_task(writer: HourlyWriter):
    last_mid = {}
    while datetime.now(timezone.utc) < END:
        try:
            async with websockets.connect(BINANCE_WS, ping_interval=20) as ws:
                log("binance conectado")
                async for raw in ws:
                    ns = time.time_ns()
                    d = json.loads(raw).get("data", {})
                    sym = d.get("s", "").lower()
                    try:
                        mid = (float(d["b"]) + float(d["a"])) / 2
                    except (KeyError, ValueError):
                        continue
                    if last_mid.get(sym) == mid:
                        continue
                    last_mid[sym] = mid
                    writer.write({"ns": ns, "s": sym, "b": d["b"], "a": d["a"]})
                    counters["binance"] += 1
                    if datetime.now(timezone.utc) >= END:
                        return
        except Exception as e:
            log(f"binance reconectando: {type(e).__name__} {e}")
            await asyncio.sleep(3)


COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
COINBASE_PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD"]


async def coinbase_task(writer: HourlyWriter):
    """Fallback de spot para runners en EE.UU. (Binance responde 451 ahi)."""
    sub = {"type": "subscribe", "product_ids": COINBASE_PRODUCTS,
           "channels": ["ticker"]}
    last_mid = {}
    while datetime.now(timezone.utc) < END:
        try:
            async with websockets.connect(COINBASE_WS, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                log("coinbase conectado")
                async for raw in ws:
                    ns = time.time_ns()
                    d = json.loads(raw)
                    if d.get("type") != "ticker":
                        continue
                    sym = d.get("product_id", "")
                    try:
                        mid = (float(d["best_bid"]) + float(d["best_ask"])) / 2
                    except (KeyError, ValueError):
                        continue
                    if last_mid.get(sym) == mid:
                        continue
                    last_mid[sym] = mid
                    writer.write({"ns": ns, "s": sym,
                                  "b": d["best_bid"], "a": d["best_ask"]})
                    counters["binance"] += 1
                    if datetime.now(timezone.utc) >= END:
                        return
        except Exception as e:
            log(f"coinbase reconectando: {type(e).__name__} {e}")
            await asyncio.sleep(3)


async def clob_window(tokens: dict, until_ts: float, writer: HourlyWriter):
    """Una conexion por ventana, suscrita a los tokens UP de los 4 activos.

    Se persiste SOLO top-of-book dedupeado + trades (el stream crudo son ~46MB/min).
    """
    ids = [t for t in tokens.values() if t]
    if not ids:
        return
    name = {v: k for k, v in tokens.items() if v}
    window_ts = int(until_ts - 5) - 300
    last_top = {}

    def write_top(ns, aid, bb, ba):
        if bb is None and ba is None:
            return
        if last_top.get(aid) == (bb, ba):
            return
        last_top[aid] = (bb, ba)
        writer.write({"ns": ns, "w": window_ts, "asset": name.get(aid, "?"),
                      "et": "top", "bb": bb, "ba": ba})
        counters["clob"] += 1

    try:
        async with websockets.connect(CLOB_WS, ping_interval=10) as ws:
            await ws.send(json.dumps({"assets_ids": ids, "type": "market"}))
            while time.time() < until_ts:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=min(10, max(1, until_ts - time.time())))
                except asyncio.TimeoutError:
                    continue
                ns = time.time_ns()
                events = json.loads(raw)
                if isinstance(events, dict):
                    events = [events]
                for ev in events:
                    et = ev.get("event_type")
                    if et == "price_change":
                        for ch in ev.get("price_changes", []):
                            write_top(ns, ch.get("asset_id"),
                                      ch.get("best_bid"), ch.get("best_ask"))
                    elif et == "book":
                        bids = ev.get("bids") or []
                        asks = ev.get("asks") or []
                        bb = max((float(b["price"]) for b in bids), default=None)
                        ba = min((float(a["price"]) for a in asks), default=None)
                        write_top(ns, ev.get("asset_id"),
                                  None if bb is None else f"{bb}",
                                  None if ba is None else f"{ba}")
                    elif et == "last_trade_price":
                        writer.write({"ns": ns, "w": window_ts,
                                      "asset": name.get(ev.get("asset_id"), "?"),
                                      "et": "trade", "p": ev.get("price"),
                                      "sz": ev.get("size"), "side": ev.get("side"),
                                      "fee": ev.get("fee_rate_bps")})
                        counters["clob"] += 1
    except Exception as e:
        log(f"clob ventana error: {type(e).__name__} {e}")


async def clob_task(writer: HourlyWriter):
    loop = asyncio.get_event_loop()
    while datetime.now(timezone.utc) < END:
        now = time.time()
        window_ts = int(now // 300 * 300)
        nxt = window_ts + 300
        # descubrir la PROXIMA ventana ~40s antes del boundary; mientras, grabar la actual
        tokens = {}
        for a in ASSETS:
            tokens[a] = await loop.run_in_executor(None, gamma_up_token, a, window_ts)
        got = sum(1 for t in tokens.values() if t)
        log(f"ventana {window_ts}: {got}/4 tokens")
        await clob_window(tokens, until_ts=nxt + 5, writer=writer)


async def flusher(*writers):
    while True:
        await asyncio.sleep(5)
        for w in writers:
            w.flush()


async def main():
    global END
    now = datetime.now(timezone.utc)
    if not SMOKE:
        if now >= END:
            log("fuera de ventana (despues de END), saliendo")
            return
        if now < START:
            log(f"esperando hasta el inicio ({START.isoformat()})")
            # chequeo contra reloj de pared: asyncio.sleep usa reloj monotonico,
            # que se pausa si el Mac duerme y correria el inicio
            while datetime.now(timezone.utc) < START:
                await asyncio.sleep(min(60, max(1, (START - datetime.now(timezone.utc)).total_seconds())))
    else:
        from datetime import timedelta
        END = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=60)
        log("SMOKE: grabando 60s")
    spot_feed = os.environ.get("SPOT_FEED", "binance")
    spot = coinbase_task if spot_feed == "coinbase" else binance_task
    bw, cw = HourlyWriter(spot_feed), HourlyWriter("clob")
    log(f"grabando hasta {END.isoformat()} (spot: {spot_feed})")
    tasks = [asyncio.create_task(spot(bw)), asyncio.create_task(clob_task(cw))]
    fl = asyncio.create_task(flusher(bw, cw))
    await asyncio.wait(tasks, timeout=(END - datetime.now(timezone.utc)).total_seconds() + 30)
    for t in [*tasks, fl]:
        t.cancel()
    bw.flush(); cw.flush()
    log(f"fin. mensajes binance={counters['binance']:,} clob={counters['clob']:,}")


if __name__ == "__main__":
    LOGS.mkdir(exist_ok=True)
    asyncio.run(main())
