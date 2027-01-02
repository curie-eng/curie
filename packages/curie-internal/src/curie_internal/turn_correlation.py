"""Header names for the stable id of one ordinary channel turn.

The worker mints the id, the runner copies it onto each hosted connector
call, and the API publishes the same value on the turn record. Factory runs
do not use this header. They keep the run and work item claims the caller
token already carries.

The runner returns one segment's token counts to the worker on the turn
result, after the ACI final, as a single JSON line whose ``type`` is
``TURN_USAGE_FRAME``. That line is not an ACI event. The worker records it
with its existing worker token.

These names are not ACI fields. The services share the spelling here
because they ship in different images and do not import one another.
"""

TURN_ID_HEADER = "X-Curie-Turn-Id"
TURN_SEGMENT_HEADER = "X-Curie-Turn-Segment"
TURN_USAGE_FRAME = "channel_turn_usage"

# The turn ids a factory runner posts on the usage report, with no models: one
# before a turn and one once that turn's usage is accepted. A turn that stays open
# on a finished request lost its usage. They are ordinary ids on the existing body,
# so an API from before them accepts both and stores nothing.
OPEN_TURN = "open:"
CLOSED_TURN = "closed:"
