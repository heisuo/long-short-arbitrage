from __future__ import annotations

from hashlib import sha256
from pathlib import Path

from app.cli.export_market_engine_golden import encode_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "market_engine_domain_golden.json"
EXPECTED_SHA256 = "5bad7c377d04a88b78be5a74773b326291b4acd5f7d9e78bf8963b162b8f1178"


def test_committed_market_engine_domain_fixture_matches_production_export() -> None:
    regenerated = encode_fixture()

    assert regenerated == FIXTURE.read_bytes()
    assert sha256(regenerated).hexdigest() == EXPECTED_SHA256
