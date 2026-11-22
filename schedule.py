"""Deterministic per-session timeline shared by publisher and load client."""
import random
from dataclasses import dataclass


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
