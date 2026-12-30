import json
from pathlib import Path

import pytest
from curie_api.connector_decisions import arguments_digest

VECTORS = json.loads(
    (Path(__file__).resolve().parents[3] / 'tests/vectors/connector-proof-digests.json').read_text()
)


@pytest.mark.parametrize('case', VECTORS['mcp'], ids=lambda case: case['name'])
def test_digest_matches_connector_proof_vector(case: dict[str, str]) -> None:
    assert arguments_digest(case['raw'].encode()) == case['sha256']


@pytest.mark.parametrize('case', VECTORS['reject_mcp'], ids=lambda case: case['name'])
def test_digest_refuses_ambiguous_arguments(case: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        arguments_digest(case['raw'].encode())
