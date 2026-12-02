"""Deterministic per-session timeline shared by publisher and load client."""
import random
from dataclasses import dataclass


WORDS = [w.encode() + b" " for w in (
    "Streaming tokens through a shared pool of blocking readers looks efficient on paper, but every "
    "wake-up re-registers one hundred keys, the event loop falls behind, and the words you are reading "
    "start arriving in clumps instead of a steady flow. Watch the gaps grow as more clients connect."
).split()]

@dataclass
class Scenario:
    sessions: int
    rate: float            # tokens/sec per stream while generating
    tokens: int            # tokens per session
    start_at: float        # epoch seconds
    mode: str = "steady"   # steady: all start together | staggered: arrivals over `window`
    window: float = 0.0
    think_min: float = 0.0  # LLM time-to-first-token (prefill) range, seconds
    think_max: float = 0.0
    pause_prob: float = 0.0  # chance of a mid-stream pause (tool call) after any token
    pause_min: float = 0.0
    pause_max: float = 0.0
    connect_lead: float = 0.2  # staggered: client connects this long before session start
    seed: int = 7

    def session_start(self, i: int) -> float:
        rng = random.Random(self.seed * 1_000_003 + i)
        if self.mode == "steady":
            return self.start_at + rng.random() / self.rate
        return self.start_at + self.window * i / self.sessions

    def timeline(self, i: int) -> list[float]:
        """Publish time of each token (len tokens+1, last is the DONE marker)."""
        rng = random.Random(self.seed * 7_919 + i)
        t = self.session_start(i) + rng.uniform(self.think_min, self.think_max)
        out = []
        step = 1.0 / self.rate
        for _ in range(self.tokens + 1):
            out.append(t)
            t += step
            if self.pause_prob and rng.random() < self.pause_prob:
                t += rng.uniform(self.pause_min, self.pause_max)
        return out

    def connect_at(self, i: int) -> float:
        if self.mode == "steady":
            return 0.0  # connect immediately; orchestrator waits for all before start_at
        return self.session_start(i) - self.connect_lead

    def replay_connect_at(self, i: int, behavior: str) -> float:
        """Scheduled replay phase; run.py checks it against observed publish brackets."""
        timeline = self.timeline(i)
        if behavior == "post_done":
            return timeline[-1] + 0.5
        if behavior != "late":
            raise ValueError(f"unknown replay behavior: {behavior}")
        rng = random.Random(self.seed * 99_917 + i)
        return timeline[0] + rng.uniform(0.25, 0.60) * (timeline[-2] - timeline[0])
