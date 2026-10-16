"""Wire envelopes for abbreviated cache/strategy fixtures.

Protocol rejection tests use the production class directly. This builder only
supplies omitted envelope fields; it does not repair invalid prices or metadata.
"""
from copy import deepcopy
from datetime import datetime, timezone

from src.betfair_odds.feed import BetfairOddsFeed


class FixtureFeed(BetfairOddsFeed):
    def apply_frame(self, frame):
        frame = deepcopy(frame)
        kind = frame.get("type")
        if kind in {"snapshot", "update", "delta"}:
            frame.setdefault("feed", "live")
            previous = self._revisions.get("live", (0, 0))
            pending = self._snapshot_chunks.get("live")
            revision = ((pending[0] if pending and "final" in frame else (previous[0] + 1, 0))
                        if kind == "snapshot" else (previous[0], previous[1] + 1))
            meta = frame.setdefault("meta", {})
            payload_key = {"snapshot": "liveMap", "update": "changed", "delta": "events"}[kind]
            event_count = len(frame.get(payload_key, {}))
            if kind == "snapshot" and pending and "final" in frame:
                event_count = self._snapshot_evidence["live"][3]
            defaults = dict(feed=frame["feed"], seq=revision[0], delta_seq=revision[1], stale=False,
                            age_ms=0, snapshot_age_ms=0, event_count=event_count,
                            receivedAt=datetime.fromtimestamp(self.wall_clock(), timezone.utc).isoformat())
            if kind == "snapshot" and pending and "final" in frame:
                received = self._snapshot_evidence["live"][0]
                defaults["receivedAt"] = datetime.fromtimestamp(received, timezone.utc).isoformat()
            for key, value in defaults.items():
                meta.setdefault(key, value)
            if kind == "snapshot" and "final" in frame:
                frame.setdefault("seq", pending[1] if pending else 0)
            if kind != "snapshot":
                frame.setdefault("removed", [])
            payload = frame.setdefault({"snapshot": "liveMap", "update": "changed", "delta": "events"}[kind], {})
            if kind == "delta":
                for event in payload.values():
                    if isinstance(event, dict):
                        event.setdefault("rows", [])
        return super().apply_frame(frame)
