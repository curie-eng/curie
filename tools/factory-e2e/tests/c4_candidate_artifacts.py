"""Shared resolution helpers for caller-supplied candidate CLI and image artifacts."""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path

from kind_install import (
    CANDIDATE_CLI_ENV,
    CANDIDATE_IMAGES_ENV,
    supplied_candidate_cli,
)

__all__ = [
    "CANDIDATE_CLI_ENV",
    "CANDIDATE_IMAGES_ENV",
    "containerd_image_references",
    "supplied_candidate_cli",
    "supplied_candidate_image",
    "supplied_candidate_images",
]


def supplied_candidate_image(component: str) -> str | None:
    """Resolve one component's prebuilt image reference from CURIE_C4_CANDIDATE_IMAGES."""
    template = os.environ.get(CANDIDATE_IMAGES_ENV, "").strip()
    if not template:
        return None
    if "{component}" not in template:
        raise RuntimeError(
            f"{CANDIDATE_IMAGES_ENV} must include the '{{component}}' placeholder: {template}"
        )
    try:
        image = template.format(component=component).strip()
    except (IndexError, KeyError, ValueError) as error:
        raise RuntimeError(
            f"{CANDIDATE_IMAGES_ENV} could not be formatted for {component}: {error}"
        ) from None
    if not image or ":" not in image.rsplit("/", 1)[-1]:
        raise RuntimeError(
            f"{CANDIDATE_IMAGES_ENV} must resolve to a tagged image reference for {component}: "
            f"{image or template}"
        )
    return image


def supplied_candidate_images(components: Iterable[str]) -> dict[str, str] | None:
    """Resolve prebuilt image references for every requested component, or None if unset."""
    names = tuple(components)
    if not os.environ.get(CANDIDATE_IMAGES_ENV, "").strip():
        return None
    resolved: dict[str, str] = {}
    for component in names:
        image = supplied_candidate_image(component)
        if image is None:
            return None
        resolved[component] = image
    return resolved


def containerd_image_references(reference: str) -> set[str]:
    """Return OCI/containerd normalized reference forms matching a Docker image tag."""
    references = {reference}
    if "/" not in reference:
        references.add("docker.io/library/" + reference)
    else:
        first = reference.split("/", 1)[0]
        if "." not in first and ":" not in first and first != "localhost":
            references.add("docker.io/" + reference)
    return references


def require_supplied_cli_or_cargo(prebuilt_cli: Path | None) -> tuple[str, ...]:
    """Return ('cargo',) only when no prebuilt candidate CLI was supplied."""
    return () if prebuilt_cli is not None else ("cargo",)
