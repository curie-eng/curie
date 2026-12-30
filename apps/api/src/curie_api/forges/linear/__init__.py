"""Linear as a tracker (ADR 0197, #6111).

A tracker-only kind: it pairs with any code host and admits by its binding's
allowlist of Linear user ids. It has no code host side.
"""

from curie_api.forges.linear.connection import LinearTrackerConnection
from curie_api.forges.registry import register

register("linear", tracker=LinearTrackerConnection, code_host=None)
