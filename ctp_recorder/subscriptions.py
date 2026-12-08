"""Paced MD requests and per-symbol acknowledgement state."""

from collections import Counter
from dataclasses import dataclass


@dataclass
class Request:
    subscribe: bool
    state: str = "queued"
    attempts: int = 0
    deadline: float = 0
    error: int | str | None = None


class Subscriptions:
    def __init__(self, settings):
        self.settings = settings
        self.desired = set()
        self.requests = {}
        self.next_batch = 0.0

    def replace(self, desired):
        for symbol in sorted(self.desired - desired):
            self.requests[symbol] = Request(False)
        for symbol in sorted(desired - self.desired):
            self.requests[symbol] = Request(True)
        for request in self.requests.values():
            if request.state == "failed":
                request.state = "queued"
                request.attempts = 0
                request.deadline = 0
        self.desired = set(desired)

    def reset_session(self):
        self.requests = {symbol: Request(True) for symbol in sorted(self.desired)}
        self.next_batch = 0

    def _retry(self, request, now, code):
        request.error = code
        if request.attempts >= self.settings.max_attempts:
            request.state = "failed"
        else:
            request.state = "queued"
            request.deadline = now + min(
                120, self.settings.retry_seconds * 2 ** min(request.attempts - 1, 8)
            )

    def acknowledge(self, subscribe, symbol, code, now):
        request = self.requests.get(symbol)
        if not request or request.subscribe != subscribe or not request.attempts:
            return
        if not code:
            if subscribe:
                request.state = "acknowledged"
                request.error = None
            else:
                del self.requests[symbol]
        elif request.state == "pending":
            self._retry(request, now, code)

    def pump(self, now, send):
        if now < self.next_batch:
            return
        self.next_batch = now + self.settings.subscribe_interval_ms / 1000
        count = 0
        for symbol, request in self.requests.items():
            if request.deadline > now:
                continue
            if request.state == "pending":
                self._retry(request, now, "ack_timeout")
            elif request.state == "queued":
                code = send(request.subscribe, symbol)
                request.attempts += 1
                if code:
                    self._retry(request, now, code)
                else:
                    request.state = "pending"
                    request.deadline = now + self.settings.ack_timeout_seconds
                count += 1
                if count == self.settings.subscribe_batch:
                    break

    def snapshot(self, seen):
        detail = {}
        counts = Counter()
        for symbol, request in self.requests.items():
            state = request.state
            if request.subscribe:
                counts[state] += 1
            detail[symbol] = dict(
                action="subscribe" if request.subscribe else "unsubscribe",
                state=state,
                attempts=request.attempts,
                error=request.error,
                seen_tick=symbol in seen,
            )
        return dict(
            desired=len(self.desired),
            acknowledged=counts["acknowledged"],
            pending=counts["pending"] + counts["queued"],
            queued=counts["queued"],
            pending_ack=counts["pending"],
            failed=counts["failed"],
            awaiting_first_tick=sum(
                row["state"] == "acknowledged" and not row["seen_tick"] for row in detail.values()
            ),
            instruments=detail,
        )
