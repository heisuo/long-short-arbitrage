from __future__ import annotations

from hashlib import sha256
from pathlib import Path

from app.cli.export_market_engine_golden import encode_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "market_engine_domain_golden.json"
EXPECTED_SHA256 = "e7773f7011ec5f99eaa050528d69cbac5b09c98b79733b13ccdbc87e60a9460a"


def test_committed_market_engine_domain_fixture_matches_production_export() -> None:
    regenerated = encode_fixture()

    assert regenerated == FIXTURE.read_bytes()
    assert sha256(regenerated).hexdigest() == EXPECTED_SHA256
