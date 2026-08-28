from __future__ import annotations

from hashlib import sha256
from pathlib import Path

from app.cli.export_market_engine_golden import encode_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "market_engine_domain_golden.json"
EXPECTED_SHA256 = "5d9d54b1f1f11b4750d92b21d0f7e8fdb4ae480486e3ce0ede3a6e0c47c4f306"


def test_committed_market_engine_domain_fixture_matches_production_export() -> None:
    regenerated = encode_fixture()

    assert regenerated == FIXTURE.read_bytes()
    assert sha256(regenerated).hexdigest() == EXPECTED_SHA256
