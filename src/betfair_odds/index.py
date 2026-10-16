"""Incremental event identity index; price-only changes do not invalidate matches."""
from bisect import bisect_left, bisect_right, insort

from .protocol import timestamp


class CandidateIndex:
    def __init__(self):
        self.identities = {}
        self.buckets = {}
        self.versions = {}
        self.generation = 0

    def clear(self):
        self.identities.clear()
        self.buckets.clear()
        self.versions.clear()
        self.generation += 1

    def sync(self, board, event_ids=None):
        if event_ids is None:
            self.clear()
            event_ids = board
        for event_id in event_ids:
            event = board.get(event_id)
            identity = None
            if event and event.get('sport') and event.get('openTimestamp'):
                identity = (event['sport'], timestamp(event['openTimestamp']), event.get('team1'), event.get('team2'))
            old = self.identities.get(event_id)
            if old == identity:
                continue
            if old is not None:
                bucket = self.buckets[old[0]]
                bucket.pop(bisect_left(bucket, (old[1], event_id)))
                self.identities.pop(event_id)
                self.versions[old[0]] = self.versions.get(old[0], 0) + 1
            if identity is not None:
                self.identities[event_id] = identity
                insort(self.buckets.setdefault(identity[0], []), (identity[1], event_id))
                self.versions[identity[0]] = self.versions.get(identity[0], 0) + 1

    def window(self, sport, starts, tolerance):
        bucket = self.buckets.get(sport, [])
        # bisect by timestamp only, so event-id contents cannot affect endpoints.
        left = bisect_left(bucket, starts - tolerance, key=lambda item: item[0])
        right = bisect_right(bucket, starts + tolerance, key=lambda item: item[0])
        return (self.generation, self.versions.get(sport, 0)), [item[1] for item in bucket[left:right]]
