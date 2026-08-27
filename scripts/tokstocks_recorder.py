#!/usr/bin/env python3
"""Recorder WS de acciones tokenizadas: xStocks (Bybit) + bStocks (Binance).

Mismo modelo que el recorder de Polymarket: top-of-book dedupeado con timestamp
local en nanosegundos, rotacion horaria, ventana START/END, modo --smoke.

Mide: gaps cross-venue y cross-emisor (NVDAx de Backed vs NVDAB de BTech, NO
fungibles), spread por hora, y comportamiento off-hours/fin de semana.
Kraken (xStocks) NO esta en su API spot publica -> queda para v2 (API partners).

Binance responde 451 en IPs de EE.UU. (runners de GitHub): se intenta
stream.binance.com y luego data-stream.binance.vision (host de market data).

Salida: data/ws/bybit_YYYYMMDD_HH.jsonl y bstocks_YYYYMMDD_HH.jsonl
Filas: {"ns", "s": simbolo, "b": best bid, "a": best ask}
"""
import asyncio
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(os.environ.get("DATA_DIR", ROOT / "data" / "ws"))
LOGS = ROOT / "logs"


def _env_ts(name: str, default: datetime) -> datetime:
    v = os.environ.get(name)
    return datetime.fromisoformat(v).astimezone(timezone.utc) if v else default


START = _env_ts("START_UTC", datetime(2026, 8, 27, 0, 0, tzinfo=timezone.utc))
END = _env_ts("END_UTC", datetime(2026, 9, 2, 14, 0, tzinfo=timezone.utc))
if os.environ.get("DURATION_MIN"):
    START = datetime.now(timezone.utc)
    END = min(END, START + timedelta(minutes=int(os.environ["DURATION_MIN"])))

# xStocks (Backed) en Bybit — curados a mano, el sufijo X solo trae falsos positivos
BYBIT_SYMBOLS = ["AAPLXUSDT", "AMZNXUSDT", "COINXUSDT", "CRCLXUSDT", "GOOGLXUSDT",
                 "HOODXUSDT", "MCDXUSDT", "METAXUSDT", "NVDAXUSDT", "TSLAXUSDT"]
# bStocks (BTech/Binance) — overlap con Bybit + indices y MSTR
BINANCE_SYMBOLS = ["AAPLBUSDT", "AMZNBUSDT", "COINBUSDT", "CRCLBUSDT", "GOOGLBUSDT",
                   "HOODBUSDT", "METABUSDT", "NVDABUSDT", "TSLABUSDT",
                   "SPYBUSDT", "QQQBUSDT", "MSTRBUSDT"]

BYBIT_WS = "wss://stream.bybit.com/v5/public/spot"
BINANCE_HOSTS = ["stream.binance.com:9443", "data-stream.binance.vision"]

SMOKE = "--smoke" in sys.argv
counters = {"bybit": 0, "bstocks": 0}


def log(msg: str):
    print(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}", flush=True)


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


async def bybit_task(writer: HourlyWriter):
    sub = {"op": "subscribe", "args": [f"orderbook.1.{s}" for s in BYBIT_SYMBOLS]}
    last = {}
    while datetime.now(timezone.utc) < END:
        try:
            async with websockets.connect(BYBIT_WS, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                log("bybit conectado")
                async for raw in ws:
                    ns = time.time_ns()
                    d = json.loads(raw)
                    data = d.get("data")
                    if not data or "orderbook" not in d.get("topic", ""):
                        continue
                    sym = data.get("s")
                    bids, asks = data.get("b") or [], data.get("a") or []
                    bb = bids[0][0] if bids else last.get(sym, (None, None))[0]
                    ba = asks[0][0] if asks else last.get(sym, (None, None))[1]
                    if last.get(sym) == (bb, ba):
                        continue
                    last[sym] = (bb, ba)
                    writer.write({"ns": ns, "s": sym, "b": bb, "a": ba})
                    counters["bybit"] += 1
                    if datetime.now(timezone.utc) >= END:
                        return
        except Exception as e:
            log(f"bybit reconectando: {type(e).__name__} {e}")
            await asyncio.sleep(3)


async def bstocks_task(writer: HourlyWriter):
    streams = "/".join(f"{s.lower()}@bookTicker" for s in BINANCE_SYMBOLS)
    last = {}
    host_i = 0
    while datetime.now(timezone.utc) < END:
        host = BINANCE_HOSTS[host_i % len(BINANCE_HOSTS)]
        url = f"wss://{host}/stream?streams={streams}"
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                log(f"binance bstocks conectado via {host}")
                async for raw in ws:
                    ns = time.time_ns()
                    d = json.loads(raw).get("data", {})
                    sym = d.get("s")
                    b, a = d.get("b"), d.get("a")
                    if not sym or last.get(sym) == (b, a):
                        continue
                    last[sym] = (b, a)
                    writer.write({"ns": ns, "s": sym, "b": b, "a": a})
                    counters["bstocks"] += 1
                    if datetime.now(timezone.utc) >= END:
                        return
        except Exception as e:
            log(f"binance bstocks reconectando ({host}): {type(e).__name__} {e}")
            host_i += 1  # rotar host (451 en runners de EE.UU. -> binance.vision)
            await asyncio.sleep(3)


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
            while datetime.now(timezone.utc) < START:
                await asyncio.sleep(min(60, max(1, (START - datetime.now(timezone.utc)).total_seconds())))
    else:
        END = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=60)
        log("SMOKE: grabando 60s")
    bw, cw = HourlyWriter("bybit"), HourlyWriter("bstocks")
    log(f"grabando hasta {END.isoformat()}")
    tasks = [asyncio.create_task(bybit_task(bw)), asyncio.create_task(bstocks_task(cw))]
    fl = asyncio.create_task(flusher(bw, cw))
    await asyncio.wait(tasks, timeout=(END - datetime.now(timezone.utc)).total_seconds() + 30)
    for t in [*tasks, fl]:
        t.cancel()
    bw.flush(); cw.flush()
    log(f"fin. mensajes bybit={counters['bybit']:,} bstocks={counters['bstocks']:,}")


if __name__ == "__main__":
    LOGS.mkdir(exist_ok=True)
    asyncio.run(main())
