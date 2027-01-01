"""The declared no-change marker accepted for an open factory follow-up."""

from __future__ import annotations


def no_change_marker_line(detail: str | None) -> str | None:
    """Return the first eligible marker line, ignoring leading quote/emphasis marks."""

    if not detail:
        return None
    for line in detail.splitlines():
        candidate = line.lstrip().lstrip(">*_").lstrip()
        if candidate.startswith("No changes needed:"):
            return candidate
    return None


def no_change_reason(detail: str | None, *, limit: int = 240) -> str | None:
    """The bounded reason after the declared no-change marker, as plain text."""

    marker = no_change_marker_line(detail)
    if marker is None:
        return None
    reason = marker.removeprefix("No changes needed:").strip()
    if reason.startswith("** "):
        reason = reason[3:]
    if not reason:
        return None
    return reason if len(reason) <= limit else reason[: limit - 3].rstrip() + "..."
