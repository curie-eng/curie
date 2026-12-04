"""Bodies of the factory policy stop (ADR 0299): ``POST /work-items/scope``.

The runner's ``propose_repair_scope`` tool posts the full proposed patch, the
model's one-word category, its evidence and the level it believes the change
needs. The API classifies the patch itself at the admitted base commit; the
model's classification can only raise the result.
"""

from typing import Final, Literal

from pydantic import BaseModel, Field

from .workitems import CompletionContractOut

# The bounds the runner checks before any request and the API checks again.
PATCH_MAX_BYTES: Final = 1024 * 1024
CATEGORY_MAX_CHARS: Final = 64
EVIDENCE_MAX: Final = 20
EVIDENCE_MAX_CHARS: Final = 500


class ScopeSubmission(BaseModel):
    """The proposed repair scope.

    ``patch`` is the full ``git diff`` against the admitted base, at most 1 MiB
    as UTF-8. ``category`` is one lower-case word (letters, digits and
    underscores, at most 64 characters). ``evidence`` holds 1 to 20 lines of at
    most 500 characters each. ``required_level`` is the autonomy level the
    model believes the change needs, 0 to 4, or ``unknown``.
    """

    patch: str = Field(min_length=1)
    category: str = Field(min_length=1, max_length=CATEGORY_MAX_CHARS)
    evidence: list[str] = Field(min_length=1, max_length=EVIDENCE_MAX)
    required_level: int | Literal["unknown"]


class ScopeEffectiveOut(BaseModel):
    """The workflow's effective autonomy policy the stop read."""

    level: int
    source: Literal["default", "override"]
    version: int


class ScopeDecisionOut(BaseModel):
    """The decision a person must answer before the work resumes.

    ``reference`` is the displayed ``D-<8 hex>v<version>``; both reply forms
    name it and ``required_level``. ``offered`` is ``once`` alone when the
    required level is unknown or the scope is never admitted at any level.
    """

    reference: str
    required_level: int | Literal["unknown"]
    effective_level: int
    effective_source: Literal["default", "override"]
    offered: list[Literal["once", "always"]]


class ScopeOut(BaseModel):
    """``proceed`` (with ``reason`` and ``effective``) or ``decision_pending``
    (with ``decision``); the other fields are omitted."""

    outcome: Literal["proceed", "decision_pending"]
    reason: Literal["policy", "allowed_once"] | None = None
    effective: ScopeEffectiveOut | None = None
    decision: ScopeDecisionOut | None = None


class ScopedCompletionContractOut(CompletionContractOut):
    """The completion contract answer with the policy stop flag (ADR 0299).

    ``scope_check`` is true only for a request whose work item an autonomy
    policy governs; the runner then mounts ``propose_repair_scope`` and must
    call it with the full diff before any publication. Absent or false
    otherwise, and an older runner ignores it.
    """

    scope_check: bool = False
