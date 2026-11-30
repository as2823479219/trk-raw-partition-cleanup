"""Alerting hook used when a cleanup step fails."""
from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request

log = logging.getLogger(__name__)


class Alerter:
    """Best-effort webhook alerting; never swallows the original failure."""

    def __init__(self, webhook: str | None = None, timeout: float = 10.0):
        self._webhook = webhook
        self._timeout = timeout
        self.sent: list[str] = []

    def send(self, subject: str, detail: str) -> bool:
        payload = {"level": "critical", "subject": subject, "detail": detail}
        log.error("ALERT %s | %s", subject, detail)
        self.sent.append(subject)
        if not self._webhook:
            return False
        request = urllib.request.Request(
            self._webhook,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                return response.status < 300
        except (urllib.error.URLError, urllib.error.HTTPError, OSError) as exc:
            # Delivery failure is logged but the caller still raises its own
            # error, so the run cannot continue on a silent path.
            log.error("alert delivery failed: %s", exc)
            return False
