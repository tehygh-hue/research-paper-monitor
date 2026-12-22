"""Entry point so the Actor can be launched with `python -m src` (Apify Dockerfile)."""

import asyncio

from .main import main

if __name__ == "__main__":
    asyncio.run(main())
