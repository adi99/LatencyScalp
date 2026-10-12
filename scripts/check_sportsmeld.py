"""
Live check of the SportsMeld connection, token, and plan.

Sends one small name-matching request to the real API, so it needs a working
SPORTSMELD_API_KEY (from the environment or .env). It places no orders and
touches no exchange.

    python scripts/check_sportsmeld.py
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import Config
from src.matching.sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldClient,
    SportsMeldError,
)

# (reference, candidate, sport, expected verdict)
CASES = [
    ("Manchester United", "Man Utd", "soccer", True),
    ("Manchester United", "Manchester City", "soccer", False),
    ("New York Yankees", "New York Y", "baseball", True),
]


async def main() -> int:
    if not Config.SPORTSMELD_API_KEY:
        print("SPORTSMELD_API_KEY is not set")
        return 1

    client = SportsMeldClient(
        Config.SPORTSMELD_API_KEY,
        base_url=Config.SPORTSMELD_BASE_URL,
        requests_per_second=Config.SPORTSMELD_REQUESTS_PER_SECOND,
        timeout_seconds=Config.SPORTSMELD_TIMEOUT_SECONDS,
    )
    failures = 0
    try:
        for reference, candidate, sport, expected in CASES:
            response = await client.match_names(reference, [candidate], sport)
            detail = response["details"][0]
            ok = detail["match"] is expected
            failures += not ok
            print(
                f"{'PASS' if ok else 'FAIL'}  {reference!r} vs {candidate!r} ({sport}): "
                f"match={detail['match']} confidence={detail.get('confidence')} "
                f"method={detail.get('method')}"
            )
    except SportsMeldAuthError as error:
        print(f"Token refused (is the plan active?): {error}")
        return 1
    except SportsMeldError as error:
        print(f"SportsMeld request failed: {error}")
        return 1
    finally:
        await client.close()

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
