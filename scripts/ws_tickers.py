import asyncio
import logging
import os
import sys
from pathlib import Path

# 允許直接用 `python scripts/ws_tickers.py` 執行而找到 src/
ROOT = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT))

from okx.ws_public import OKXPublicWS, run_until_stopped  # noqa: E402

logging.basicConfig(
    level=logging.INFO, format="[%(asctime)s] %(levelname)s %(message)s"
)

INSTRUMENTS = os.getenv("OKX_TICKERS", "BTC-USDT-SWAP,ETH-USDT-SWAP").split(",")


def pretty_print_tick(msg: dict):
    """
    OKX tickers payload example:
    {
      "arg":{"channel":"tickers","instId":"BTC-USDT-SWAP"},
      "data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","last":"...","bidPx":"...","askPx":"...","ts":"..."}]
    }
    """
    if "arg" in msg and msg.get("arg", {}).get("channel") == "tickers":
        inst = msg["arg"].get("instId")
        for row in msg.get("data", []):
            last = row.get("last")
            bid = row.get("bidPx")
            ask = row.get("askPx")
            ts = row.get("ts")
            print(f"{ts} {inst} last={last} bid={bid} ask={ask}")


async def main():
    client = OKXPublicWS(
        instruments=INSTRUMENTS,
        channels=["tickers"],
        active_ping_interval=20.0,
        idle_timeout=90.0,
        max_backoff=30.0,
    )
    client.on_message = pretty_print_tick
    await run_until_stopped(client.start())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # Windows fallback when signal handlers aren't available
        pass
