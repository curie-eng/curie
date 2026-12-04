"""The names and plain-language meaning of each factory autonomy level (ADR 0299).

This is the one copy. The settings readback serves it, the console renders it
from the API and the CLI prints it from the readback.
"""

from __future__ import annotations

from dataclasses import dataclass

from .factory_autonomy import AutonomyLevel


@dataclass(frozen=True)
class LevelDescription:
    level: AutonomyLevel
    name: str
    description: str


LEVELS: tuple[LevelDescription, ...] = (
    LevelDescription(AutonomyLevel.OFF, "Off", "Leave this workflow's signals alone."),
    LevelDescription(
        AutonomyLevel.SUPERVISED,
        "Supervised",
        "Investigate and show a plan; ask before making any engineering choice.",
    ),
    LevelDescription(
        AutonomyLevel.GUIDED,
        "Guided",
        "Make implementation-detail decisions, including ordinary local test fixes; "
        "ask about service structure, shared boundaries and architecture.",
    ),
    LevelDescription(
        AutonomyLevel.TRUSTED,
        "Trusted",
        "Also decide structure within one service; ask about shared boundaries and architecture.",
    ),
    LevelDescription(
        AutonomyLevel.AUTONOMOUS,
        "Autonomous",
        "Also decide known shared service contracts; ask about architecture, including "
        "adding a service or a new public API.",
    ),
)

ALWAYS_ASK = (
    "Architectural and unknown scope always ask, even at Autonomous. "
    "There is no standing permission for unknown scope."
)


def level_name(level: AutonomyLevel) -> str:
    return LEVELS[level].name
