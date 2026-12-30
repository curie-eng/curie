"""Operator installed source proof verification for HTTP invocation."""

from importlib import metadata
from inspect import iscoroutinefunction
from typing import Annotated, Any, Protocol, Self, cast

from curie_internal import identity_context as codec
from curie_internal.identity_authority import BUILTIN_CHANNEL_KINDS
from pydantic import Field, SerializerFunctionWrapHandler, model_serializer, model_validator

from curie_api.schemas.channels import CHANNEL_KIND
from curie_api.schemas.http_identity import FactsModel, Issuer

ENTRY_POINT_GROUP = "curie.channel_source_authenticator.v1"
Slug = Annotated[str, Field(max_length=256, pattern=CHANNEL_KIND.pattern)]
SourceIssuer = Annotated[Issuer, Field(max_length=2048)]


class SourceRegistrationV1(FactsModel):
    """Protected configuration for one source on one binding."""

    schema_version: codec.Version
    receiver_id: codec.CanonicalUUID
    generation: codec.Generation
    tenant_id: codec.CanonicalUUID
    channel_identity_id: codec.CanonicalUUID
    provider_installation_id: codec.CanonicalUUID
    binding_id: codec.CanonicalUUID
    kind: Slug
    namespace: codec.ContextNamespaceV1
    issuer: SourceIssuer
    authenticator: Slug

    @model_validator(mode="after")
    def external_kind(self) -> Self:
        if self.kind in BUILTIN_CHANNEL_KINDS:
            raise ValueError("reserved_channel_kind")
        return self

    @property
    def binding_ids(self) -> tuple[str, ...]:
        return (self.binding_id,)


class ExpectedIdentityV1(FactsModel):
    """Directory identity a source signs as the lookup result it expects."""

    issuer: SourceIssuer
    subject: codec.Identifier


class SourceAttestationV1(FactsModel):
    """Claims authenticated by the installed verifier from one opaque proof.

    ``expected_identity`` is optional. When it is absent, admission is unchanged.
    When it is present, the verified proof binds the issuer and subject the
    source expects the directory lookup to resolve.
    """

    schema_version: codec.Version
    receiver_id: codec.CanonicalUUID
    receiver_generation: codec.Generation
    binding_id: codec.CanonicalUUID
    binding_generation: codec.ChannelGeneration
    body_sha256: codec.Digest
    delivery_id: codec.Identifier
    issuer: SourceIssuer
    subject: codec.Identifier
    expected_identity: ExpectedIdentityV1 | None = None

    @model_serializer(mode="wrap")
    def omit_absent_expectation(
        self, handler: SerializerFunctionWrapHandler,
    ) -> dict[str, Any]:
        """Keep an absent expectation out of the signed delivery digest."""
        payload = cast("dict[str, Any]", handler(self))
        if self.expected_identity is None:
            payload.pop("expected_identity", None)
        return payload


class SourceAuthenticatorV1(Protocol):
    async def __call__(self, proof: str, /) -> SourceAttestationV1 | None:
        """Verify the proof against operator provisioned trust."""


def load_source_authenticator(name: str) -> SourceAuthenticatorV1:
    matches = metadata.entry_points(group=ENTRY_POINT_GROUP, name=name)
    if len(matches) != 1:
        raise ValueError("invalid_source_authenticator")
    verifier = next(iter(matches)).load()
    if not iscoroutinefunction(verifier):
        raise ValueError("invalid_source_authenticator")
    return cast("SourceAuthenticatorV1", verifier)
