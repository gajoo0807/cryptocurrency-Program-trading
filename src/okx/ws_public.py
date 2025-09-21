import asyncio
import contextlib
import logging
import os
import random
import signal
import time
from typing import Callable, Dict, List, Optional

import orjson
import websockets
from websockets import WebSocketClientProtocol

OKX_WS_PUBLIC = os.getenv("OKX_WS_PUBLIC", "wss://ws.okx.com:8443/ws/v5/public")

# ---- logger ----
logger = logging.getLogger("okx.ws_public")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s"))
logger.addHandler(handler)


class OKXPublicWS:
    """
    Minimal OKX public WS client (v5):
      - connects to public endpoint
      - auto resubscribe on reconnect
      - heartbeat: replies pong when ping is received
      - optional active ping every interval to keep connection fresh
    """

    def __init__(
        self,
        url: str = OKX_WS_PUBLIC,
        instruments: Optional[List[str]] = None,
        channels: Optional[List[str]] = None,
        active_ping_interval: float = 20.0,
        idle_timeout: float = 60.0,
        max_backoff: float = 30.0,
    ):
        self.url = url
        self.instruments = instruments or []
        self.channels = channels or []
        self.active_ping_interval = active_ping_interval
        self.idle_timeout = idle_timeout
        self.max_backoff = max_backoff

        self._ws: Optional[WebSocketClientProtocol] = None
        self._recv_task: Optional[asyncio.Task] = None
        self._ping_task: Optional[asyncio.Task] = None
        self._last_msg_ts: float = 0.0
        self._running = False

        # callbacks
        self.on_message: Optional[Callable[[Dict], None]] = None
        self.on_connect: Optional[Callable[[], None]] = None
        self.on_disconnect: Optional[Callable[[], None]] = None

    # ---------- public API ----------
    async def start(self):
        self._running = True
        backoff = 1.0
        while self._running:
            try:
                logger.info(f"Connecting to {self.url}")
                async with websockets.connect(self.url, ping_interval=None) as ws:
                    self._ws = ws
                    self._last_msg_ts = time.time()
                    await self._resubscribe()
                    if self.on_connect:
                        self.on_connect()

                    self._recv_task = asyncio.create_task(self._recv_loop())
                    self._ping_task = asyncio.create_task(self._active_ping_loop())

                    # monitor idle timeout
                    while self._running and self._ws == ws:
                        await asyncio.sleep(1.0)
                        if time.time() - self._last_msg_ts > self.idle_timeout:
                            logger.warning("Idle timeout reached, reconnecting...")
                            await self._close_ws()
                            break

                    backoff = 1.0  # reset backoff after a healthy session
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"WS error: {e}")
                jitter = random.uniform(0, 0.25 * backoff)
                wait = min(self.max_backoff, backoff + jitter)
                logger.info(f"Reconnecting in {wait:.1f}s...")
                await asyncio.sleep(wait)
                backoff = min(self.max_backoff, backoff * 2)

        await self._close_ws()

    async def stop(self):
        self._running = False
        await self._close_ws()

    async def subscribe_tickers(self, inst_ids: List[str]):
        for inst in inst_ids:
            await self._send_json(
                {"op": "subscribe", "args": [{"channel": "tickers", "instId": inst}]}
            )
            logger.info(f"Subscribed tickers:{inst}")

    # ---------- internal ----------
    async def _resubscribe(self):
        """Resubscribe tickers for all instruments."""
        if not self.instruments:
            return
        await self.subscribe_tickers(self.instruments)

    async def _recv_loop(self):
        assert self._ws is not None
        ws = self._ws
        try:
            async for raw in ws:
                self._last_msg_ts = time.time()
                # handle plain ping/pong frames first (some gateways)
                if raw == "ping" or raw == b"ping":
                    await self._send_pong()
                    continue
                if raw == "pong" or raw == b"pong":
                    continue

                try:
                    msg = orjson.loads(raw)
                except Exception:
                    logger.debug(f"Non-JSON message: {raw!r}")
                    continue

                # heartbeat
                if isinstance(msg, dict) and msg.get("event") == "error":
                    logger.error(f"Server error: {msg}")
                    continue

                # OKX ping/pong (some gateways send plain "ping")
                if msg == "ping" or (isinstance(msg, dict) and msg.get("op") == "ping"):
                    await self._send_pong()
                    continue

                # normal data message
                if self.on_message and isinstance(msg, dict):
                    self.on_message(msg)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.warning(f"recv loop ended: {e}")
        finally:
            if self.on_disconnect:
                self.on_disconnect()

    async def _active_ping_loop(self):
        """Optional active ping to keep NAT/firewalls happy."""
        try:
            while self._running and self._ws is not None:
                await asyncio.sleep(self.active_ping_interval)
                await self._send_ping()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.debug(f"active ping loop stopped: {e}")

    async def _send_ping(self):
        if self._ws is None:
            return
        try:
            await self._ws.send("ping")
        except Exception as e:
            logger.debug(f"send error: {e}")

    async def _send_pong(self):
        if self._ws is None:
            return
        try:
            await self._ws.send("pong")
        except Exception as e:
            logger.debug(f"send error: {e}")

    async def _send_json(self, obj):
        if self._ws is None:
            return
        try:
            if isinstance(obj, (dict, list)):
                data = orjson.dumps(obj).decode("utf-8")
            elif isinstance(obj, (bytes, bytearray)):
                data = obj
            else:
                data = str(obj)
            await self._ws.send(data)
        except Exception as e:
            logger.debug(f"send error: {e}")

    async def _close_ws(self):
        # cancel tasks
        for t in (self._recv_task, self._ping_task):
            if t and not t.done():
                t.cancel()
                with contextlib.suppress(Exception):
                    await t
        self._recv_task = None
        self._ping_task = None

        # close socket
        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None


# -------- utility runner with signals --------
async def run_until_stopped(coro):
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _signal_handler():
        logger.info("Received stop signal, shutting down gracefully...")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _signal_handler)

    task = asyncio.create_task(coro)
    await stop_event.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
