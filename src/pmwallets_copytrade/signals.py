from __future__ import annotations

import asyncio
from typing import Any

from pmwallets import PmwError


async def read_signals(client: Any, engine: Any, sc: Any) -> None:
    """One round. New signals come from the top of the list; the ones the bot holds are read by id, because a held signal
    can be pushed off that list by newer ones and its fading must still be seen. Oldest first."""
    r = await client.signals(source=sc.source, limit=50)
    for s in reversed(r["entries"]):
        await engine.on_signal(s)
    if not sc.exitOnFading:
        return
    held = engine.held_signals()
    for i in range(0, len(held), 50):
        page = await client.signals(ids=",".join(held[i:i + 50]), limit=50)
        for s in page["entries"]:
            await engine.on_signal(s)


async def poll_signals(client: Any, engine: Any, sc: Any, log: Any) -> None:
    """Signals are read, not streamed: a list survives a reconnect. A plan without signals is said once, and reading stops."""
    while True:
        await asyncio.sleep(sc.pollSec)
        try:
            await read_signals(client, engine, sc)
        except PmwError as err:
            if err.status == 403:
                log.error("signals are part of the Pro and Max plans: this account has neither, so the bot does not act on them")
                return
            log.warn("could not read signals; trying again", {"error": str(err)})
        except Exception as err:
            log.warn("could not read signals; trying again", {"error": str(err)})
