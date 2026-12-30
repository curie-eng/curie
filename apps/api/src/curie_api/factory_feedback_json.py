r"""JSON text for factory review feedback provenance (#5657).

``json.dumps(..., ensure_ascii=False)`` leaves U+2028 (LINE SEPARATOR) and
U+2029 (PARAGRAPH SEPARATOR) as raw code points in the JSON text, where one
consumer reads them as whitespace and another rejects the line. Escaped as
their six-character ``\u2028`` and ``\u2029`` forms they are ordinary JSON
string contents again, and ``json.loads`` still returns the original
characters. Every other non-ASCII character stays readable: only these two
separators are escaped.
"""

from __future__ import annotations

import json
from typing import Any

# One translation table, so both replacements apply in a single pass.
_LINE_SEPARATORS = str.maketrans(
    {
        "\u2028": "\\u2028",
        "\u2029": "\\u2029",
    }
)


def feedback_json(value: Any) -> str:
    """Feedback provenance as JSON text, with U+2028 and U+2029 escaped."""

    return json.dumps(value, ensure_ascii=False).translate(_LINE_SEPARATORS)
