"""Python 3.14-compatible entry point for pproxy's CLI."""
from __future__ import annotations

import asyncio


def main() -> None:
    # pproxy 2.7.x still calls asyncio.get_event_loop() during startup.
    # Python 3.14 no longer creates a loop implicitly in the main thread.
    asyncio.set_event_loop(asyncio.new_event_loop())
    from pproxy.server import main as pproxy_main

    pproxy_main()


if __name__ == "__main__":
    main()
