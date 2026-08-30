from __future__ import annotations

from hashlib import sha256
from pathlib import Path

from app.cli.export_market_engine_golden import encode_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "market_engine_domain_golden.json"
EXPECTED_SHA256 = "ce6d141c297ce59aad27aed067e627a2416218b0b51970a8e2e63b7a320b9e55"


def test_committed_market_engine_domain_fixture_matches_production_export() -> None:
    regenerated = encode_fixture()

    assert regenerated == FIXTURE.read_bytes()
    assert sha256(regenerated).hexdigest() == EXPECTED_SHA256
