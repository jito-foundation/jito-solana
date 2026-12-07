"""Build a bounded timeline from operator-sanitized BlockEngineStage observations.

Normalize existing log/metric rows to {kind, observed_at, source, ...} first.
Kinds: probe, connect_attempt, connected, disconnected, stream_stats.
The source is an opaque local reference, not an endpoint URL or credential.
Run with JSON array on stdin; --test runs synthetic fixtures.
"""
import datetime as dt
import json
import sys
import unittest

MAX_EVENTS = 256
KINDS = {"probe", "connect_attempt", "connected", "disconnected", "stream_stats"}

def review(events):
    if not isinstance(events, list) or len(events) > MAX_EVENTS:
        raise ValueError("expected at most 256 events")
    timeline, seen = [], set()
    previous = None
    for event in events:
        kind = event["kind"]
        if kind not in KINDS:
            raise ValueError("unknown event kind")
        source = event["source"]
        if not isinstance(source, str) or not source or len(source) > 80:
            raise ValueError("source must be a short opaque reference")
        timestamp = dt.datetime.fromisoformat(event["observed_at"].replace("Z", "+00:00"))
        if timestamp.tzinfo is None or (previous is not None and timestamp < previous):
            raise ValueError("timestamps must be offset-aware and ordered")
        previous = timestamp
        seen.add(kind)
        entry = {"kind": kind, "observed_at": event["observed_at"], "source": source}
        if kind in ("probe", "connect_attempt"):
            latency = event.get("latency_us")
            entry["latency_us"] = str(latency) if type(latency) is int and 0 <= latency < 2**64-1 else None
            entry["measurement"] = "measured" if entry["latency_us"] is not None else "unknown"
        if kind == "probe":
            entry["outcome"] = event.get("outcome") if event.get("outcome") in ("success", "failure") else "unknown"
        if kind == "stream_stats":
            for key in ("packets", "bundles"):
                v = event.get(key)
                entry[key] = str(v) if type(v) is int and v >= 0 else None
        timeline.append(entry)
    states = [row["kind"] for row in timeline if row["kind"] in ("connected", "disconnected")]
    return {"schema_version": 1, "timeline": timeline,
            "last_observed_connection": states[-1] if states else "unknown",
            "missing": sorted({"probe", "connect_attempt", "stream_stats"} - seen),
            "limitations": ["no current-state or validator-fault inference", "no endpoint or remediation actions"]}

class Tests(unittest.TestCase):
    def event(self, kind, **fields):
        return {"kind": kind, "observed_at": "2025-01-01T00:00:00Z", "source": "fixture", **fields}
    def test_healthy(self):
        result = review([self.event("probe", latency_us=50, outcome="success"), self.event("connect_attempt"), self.event("connected"), self.event("stream_stats", packets=0)])
        self.assertEqual(result["last_observed_connection"], "connected")
        self.assertEqual(result["timeline"][0]["latency_us"], "50")
        self.assertEqual(result["timeline"][-1]["packets"], "0")
    def test_fallback(self):
        result = review([self.event("probe", outcome="failure"), self.event("connect_attempt", latency_us=2**64-1)])
        self.assertEqual(result["timeline"][-1]["measurement"], "unknown")
        self.assertEqual(result["last_observed_connection"], "unknown")
    def test_interrupted(self):
        result = review([self.event("connected"), self.event("disconnected", secret="do not export")])
        self.assertEqual(result["last_observed_connection"], "disconnected")
        self.assertNotIn("secret", json.dumps(result))
        self.assertIn("stream_stats", result["missing"])
    def test_bound(self):
        with self.assertRaises(ValueError):
            review([self.event("connected")] * (MAX_EVENTS+1))

if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]:
        unittest.main(argv=[sys.argv[0]])
    else:
        print(json.dumps(review(json.load(sys.stdin)), indent=2))
