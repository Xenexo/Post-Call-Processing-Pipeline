import re
import logging
from dataclasses import dataclass
from enum import Enum
from typing import List, Dict

logger = logging.getLogger(__name__)


class ProcessingLane(Enum):
    SKIP = "skip"
    URGENT = "urgent"
    NORMAL = "normal"
    DEFERRED = "deferred"


@dataclass
class TriageResult:
    lane: ProcessingLane
    reason: str
    turn_count: int
    matched_signals: List[str]


_URGENT_PATTERNS = [
    r"\b(confirm|confirmed|book|booked|schedule|scheduled|appointment|demo|visit|rebook)\b",
    r"\b(escalat|manager|complaint|legal|unacceptable|frustrated|angry)\b",
    r"\b(3 pm|3:30|tomorrow|next week|tonight|this evening)\b",
]

_DEFERRED_PATTERNS = [
    r"\b(not interested|don[''t]+ call|remove|wrong number|wrong no)\b",
    r"\b(already (bought|purchased|done|booked))\b",
    r"\b(busy|call later|baad mein|later)\b",
]

_HOT_DISPOSITIONS = {"rebook_confirmed", "demo_booked", "escalation_needed"}
_COLD_DISPOSITIONS = {"not_interested", "already_done", "wrong_number"}


def _compile(patterns: List[str]) -> re.Pattern:
    return re.compile("|".join(patterns), re.IGNORECASE)


_URGENT_RE = _compile(_URGENT_PATTERNS)
_DEFERRED_RE = _compile(_DEFERRED_PATTERNS)


def triage_transcript(transcript: List[Dict]) -> TriageResult:
    turn_count = len(transcript)

    if turn_count < 4:
        return TriageResult(
            lane=ProcessingLane.SKIP,
            reason="short_transcript",
            turn_count=turn_count,
            matched_signals=[],
        )

    customer_text = " ".join(
        t.get("content", "") for t in transcript if t.get("role") == "customer"
    )

    urgent_matches = _URGENT_RE.findall(customer_text)
    deferred_matches = _DEFERRED_RE.findall(customer_text)

    if urgent_matches and not deferred_matches:
        return TriageResult(
            lane=ProcessingLane.URGENT,
            reason="hot_signal_detected",
            turn_count=turn_count,
            matched_signals=urgent_matches,
        )

    if deferred_matches and not urgent_matches:
        return TriageResult(
            lane=ProcessingLane.DEFERRED,
            reason="cold_signal_detected",
            turn_count=turn_count,
            matched_signals=deferred_matches,
        )

    return TriageResult(
        lane=ProcessingLane.NORMAL,
        reason="ambiguous_or_mixed_signals",
        turn_count=turn_count,
        matched_signals=urgent_matches + deferred_matches,
    )


def lane_to_queue(lane: ProcessingLane) -> str:
    from src.config import settings

    mapping = {
        ProcessingLane.URGENT: settings.POSTCALL_QUEUE_URGENT,
        ProcessingLane.NORMAL: settings.POSTCALL_QUEUE_NORMAL,
        ProcessingLane.DEFERRED: settings.POSTCALL_QUEUE_DEFERRED,
    }
    return mapping.get(lane, settings.POSTCALL_QUEUE_NORMAL)
