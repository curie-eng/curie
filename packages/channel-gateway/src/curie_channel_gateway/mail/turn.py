"""Prepare the admitted email's references and text for the channel port."""

from __future__ import annotations

import json
import re
import secrets
from typing import Any

from .provider import AttachmentProvider, Failure, MailAttachment, Message

MAX_TURN_BYTES = 252 * 1024
MAX_TEXT_BYTES = 200 * 1024
MAX_FILES = 10
MAX_FILE_BYTES = 32 * 1024 * 1024
CUT_NOTICE = (
    "\n\n[This message was too long to pass on whole, so the rest of it was left out here.]"
)
FILE_NOTICE = "\n\n[One or more email attachments could not be included.]"
_FORWARD = re.compile(r"^\s*(?:fw|fwd)\s*:", re.IGNORECASE)


def message_text(message: Message) -> str:
    if _FORWARD.match(message.subject):
        body = message.text or message.html or message.new_text or message.new_html
    else:
        body = message.new_text or message.text or message.new_html or message.html
    return f"{message.subject}\n\n{body or ''}"


def _usable(value: object, maximum: int) -> bool:
    return isinstance(value, str) and 0 < len(value) <= maximum and bool(value.strip())


def attachment_refs(
    provider: AttachmentProvider,
    message_id: str,
) -> tuple[list[dict[str, Any]], dict[str, str], str]:
    """Issue a random handle only for a file that fits the channel contract."""
    listed = provider.list_attachments(message_id)
    if isinstance(listed, Failure):
        return [], {}, FILE_NOTICE
    refs: list[dict[str, Any]] = []
    origins: dict[str, str] = {}
    omitted = False
    for item in listed:
        if len(refs) == MAX_FILES:
            omitted = True
            break
        if (
            not isinstance(item, MailAttachment)
            or not _usable(item.id, 512)
            or item.id in origins.values()
            or not _usable(item.name, 1024)
            or (item.mime_type is not None and not _usable(item.mime_type, 255))
            or (
                item.size_bytes is not None
                and (type(item.size_bytes) is not int or not 0 <= item.size_bytes <= MAX_FILE_BYTES)
            )
        ):
            omitted = True
            continue
        handle = secrets.token_urlsafe(24)
        refs.append(
            {
                "id": handle,
                "name": item.name,
                "mime_type": item.mime_type,
                "size_bytes": item.size_bytes,
            }
        )
        origins[handle] = item.id
    return refs, origins, FILE_NOTICE if omitted else ""


def turn_bytes(turn: dict[str, Any], *, signed: bool) -> bytes:
    if signed:
        return json.dumps(turn, sort_keys=True, separators=(",", ":")).encode()
    return json.dumps(turn).encode()


def fit_turn(
    turn: dict[str, Any],
    *,
    signed: bool,
    file_notice: str = "",
) -> dict[str, Any] | None:
    """Keep the longest whole-character prefix that fits both byte budgets."""
    original = turn["text"]
    fixed = len(turn_bytes({**turn, "text": ""}, signed=signed))

    def fits(text: str) -> bool:
        # json.dumps("") already supplied the two quotes in the fixed fields.
        return (
            len(text.encode()) <= MAX_TEXT_BYTES
            and fixed + len(json.dumps(text)) - 2 <= MAX_TURN_BYTES
        )

    if len(original) <= MAX_TEXT_BYTES and fits(original + file_notice):
        return {**turn, "text": original + file_notice} if file_notice else turn
    suffix = file_notice + CUT_NOTICE
    if not fits(suffix):
        return None
    low, high = 0, min(len(original), MAX_TEXT_BYTES)
    while low < high:
        middle = (low + high + 1) // 2
        if fits(original[:middle] + suffix):
            low = middle
        else:
            high = middle - 1
    return {**turn, "text": original[:low] + suffix}
