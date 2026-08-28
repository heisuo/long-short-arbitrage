from __future__ import annotations

from hashlib import sha256
from pathlib import Path

from app.cli.export_market_engine_golden import encode_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "market_engine_domain_golden.json"
EXPECTED_SHA256 = "ef5899d5487ebc2bfbce32c60eb29f897447cd93220a099362e90e70d6e95353"


def test_committed_market_engine_domain_fixture_matches_production_export() -> None:
    regenerated = encode_fixture()

    assert regenerated == FIXTURE.read_bytes()
    assert sha256(regenerated).hexdigest() == EXPECTED_SHA256
