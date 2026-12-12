"""Header names for the stable id of one ordinary channel turn.

The worker mints the id, the runner copies it onto each hosted connector
call, and the API publishes the same value on the turn record. Factory runs
do not use this header. They keep the run and work item claims the caller
token already carries.

These names are not ACI fields. The three services share the spelling here
because they ship in different images and do not import one another.
"""

TURN_ID_HEADER = "X-Curie-Turn-Id"
TURN_SEGMENT_HEADER = "X-Curie-Turn-Segment"
TURN_USAGE_URL_HEADER = "X-Curie-Turn-Usage-Url"
TURN_USAGE_TOKEN_HEADER = "X-Curie-Turn-Usage-Token"
TURN_USAGE_SCOPE = "channel.turn"
