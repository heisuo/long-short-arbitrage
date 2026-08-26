from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from app.services.trigger_candidate import (
    StaleTriggerCandidate,
    TriggerCandidate,
    TriggerCandidateState,
    validate_candidate,
)


NOW = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)


def valid_case():
    candidate = TriggerCandidate(
        kind="local_trigger",
        contract="SOXL_USDT",
        quote_sequence=17,
        received_at=NOW - timedelta(milliseconds=50),
        config_version=3,
        position_version=9,
        identity="group:4:run:8",
    )
    state = TriggerCandidateState(
        quote_sequence=17,
        config_version=3,
        position_version=9,
        identity="group:4:run:8",
    )
    return candidate, state, NOW


@pytest.mark.parametrize(
    "mutation",
    ["expired", "config_changed", "position_changed", "sequence_regressed"],
)
def test_candidate_validation_fails_closed(mutation: str) -> None:
    candidate, state, now = valid_case()
    if mutation == "expired":
        now += timedelta(milliseconds=151)
    elif mutation == "config_changed":
        state = replace(state, config_version=4)
    elif mutation == "position_changed":
        state = replace(state, position_version=10)
    else:
        state = replace(state, quote_sequence=18)

    with pytest.raises(StaleTriggerCandidate):
        validate_candidate(candidate, state, now)


def test_candidate_validation_accepts_fresh_matching_state() -> None:
    candidate, state, now = valid_case()

    validate_candidate(candidate, state, now)


def test_candidate_validation_rejects_identity_change_and_future_clock() -> None:
    candidate, state, now = valid_case()

    with pytest.raises(StaleTriggerCandidate, match="identity"):
        validate_candidate(candidate, replace(state, identity="group:4:run:9"), now)
    with pytest.raises(StaleTriggerCandidate, match="timestamp"):
        validate_candidate(
            replace(candidate, received_at=now + timedelta(milliseconds=1)),
            state,
            now,
        )
