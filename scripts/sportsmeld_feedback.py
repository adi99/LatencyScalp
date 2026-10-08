"""
Report a wrong SportsMeld match so it is fixed at the source.

SportsMeld decides which Kalshi or Polymarket game a Pinnacle event is, and
which outcome is each team. When the logs show a wrong answer, report it:
reports go to SportsMeld's review queue and future retraining. Places no
orders and touches no exchange. Needs SPORTSMELD_API_KEY (environment or .env).

A wrong game pairing (as logged by "SportsMeld matched ... → ..."):

    python scripts/sportsmeld_feedback.py fp --sport soccer \
        --event "Pacific FC" "Forge FC" --event "Pacific FC W" "Forge FC W"

A missed or wrong team-name verdict:

    python scripts/sportsmeld_feedback.py fn --sport basketball \
        --names "Dallas Mavericks" "DAL Mavericks" --notes "Kalshi outcome name"

fp = it said match but they differ; fn = it said no match but they are the same.
"""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import List, Optional

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import Config  # noqa: E402
from src.matching.sportsmeld_client import SportsMeldClient, SportsMeldError  # noqa: E402

SPORTS = ["soccer", "basketball", "tennis", "american_football", "volleyball", "ice_hockey", "baseball", "rugby"]


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Report a wrong SportsMeld match.")
    parser.add_argument("kind", choices=["fp", "fn"], help="fp: matched but different; fn: missed a match")
    parser.add_argument("--sport", required=True, choices=SPORTS)
    what = parser.add_mutually_exclusive_group(required=True)
    what.add_argument("--names", nargs=2, metavar=("NAME1", "NAME2"), help="two team or player names")
    what.add_argument("--event", nargs=2, action="append", metavar=("LEFT", "RIGHT"),
                      help="an event as home and away; give exactly two --event")
    parser.add_argument("--notes", help="optional context, e.g. the venue and tickers involved")
    args = parser.parse_args(argv)
    if args.event is not None and len(args.event) != 2:
        parser.error("give exactly two --event options")
    return args


async def submit(args: argparse.Namespace, client: SportsMeldClient) -> dict:
    if args.event:
        return await client.submit_feedback(kind=args.kind, sport=args.sport, event1=tuple(args.event[0]),
                                            event2=tuple(args.event[1]), notes=args.notes)
    return await client.submit_feedback(kind=args.kind, sport=args.sport, name1=args.names[0],
                                        name2=args.names[1], notes=args.notes)


async def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    if not Config.SPORTSMELD_API_KEY:
        print("SPORTSMELD_API_KEY is not set")
        return 1
    client = SportsMeldClient(Config.SPORTSMELD_API_KEY, base_url=Config.SPORTSMELD_BASE_URL,
                              requests_per_second=Config.SPORTSMELD_REQUESTS_PER_SECOND,
                              timeout_seconds=Config.SPORTSMELD_TIMEOUT_SECONDS)
    try:
        response = await submit(args, client)
    except SportsMeldError as error:
        print(f"Report not accepted: {error}")
        return 1
    finally:
        await client.close()
    print(f"Reported to SportsMeld: {response}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
