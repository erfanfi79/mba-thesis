"""Contracts for future annotations on source records; no inference provider is configured."""

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol


@dataclass(frozen=True)
class RiskAnnotation:
    ticker: str
    risk_category: str
    model_version: str
    prompt_version: str
    analysis_timestamp: datetime
    message_id: str | None = None
    filing_id: str | None = None
    created_at: datetime | None = None


class RiskAnnotator(Protocol):
    def annotate(
        self,
        text: str,
        *,
        ticker: str,
        categories: tuple[str, ...],
        message_id: str | None = None,
        filing_id: str | None = None,
    ) -> list[RiskAnnotation]:
        """Return versioned annotations drawn from the supplied taxonomy."""
        ...
