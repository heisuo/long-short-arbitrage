"""Fail-closed validation for read-only market trigger candidates."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import re


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_KIND_RE = re.compile(r"[a-z][a-z0-9_]{1,47}\Z")
_IDENTITY_RE = re.compile(r"[A-Za-z0-9_.:-]{1,120}\Z")
_MAX_AGE = timedelta(milliseconds=200)


class StaleTriggerCandidate(RuntimeError):
    """Candidate state can no longer authorize a full execution review."""


def _positive_version(name: str, value: int) -> None:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} is invalid")


@dataclass(frozen=True, slots=True)
class TriggerCandidate:
    kind: str
    contract: str
    quote_sequence: int
    received_at: datetime
    config_version: int
    position_version: int
    identity: str

    def __post_init__(self) -> None:
        if not isinstance(self.kind, str) or _KIND_RE.fullmatch(self.kind) is None:
            raise ValueError("trigger candidate kind is invalid")
        if (
            not isinstance(self.contract, str)
            or _CONTRACT_RE.fullmatch(self.contract) is None
        ):
            raise ValueError("trigger candidate contract is invalid")
        if type(self.quote_sequence) is not int or self.quote_sequence < 1:
            raise ValueError("trigger candidate sequence is invalid")
        if not isinstance(self.received_at, datetime) or self.received_at.tzinfo is None:
            raise ValueError("trigger candidate timestamp is invalid")
        _positive_version("trigger candidate config version", self.config_version)
        _positive_version("trigger candidate position version", self.position_version)
        if (
            not isinstance(self.identity, str)
            or _IDENTITY_RE.fullmatch(self.identity) is None
        ):
            raise ValueError("trigger candidate identity is invalid")


@dataclass(frozen=True, slots=True)
class TriggerCandidateState:
    quote_sequence: int
    config_version: int
    position_version: int
    identity: str

    def __post_init__(self) -> None:
        if type(self.quote_sequence) is not int or self.quote_sequence < 1:
            raise ValueError("trigger state sequence is invalid")
        _positive_version("trigger state config version", self.config_version)
        _positive_version("trigger state position version", self.position_version)
        if (
            not isinstance(self.identity, str)
            or _IDENTITY_RE.fullmatch(self.identity) is None
        ):
            raise ValueError("trigger state identity is invalid")


def validate_candidate(
    candidate: TriggerCandidate,
    state: TriggerCandidateState,
    now: datetime,
) -> None:
    if not isinstance(candidate, TriggerCandidate) or not isinstance(
        state, TriggerCandidateState
    ):
        raise TypeError("trigger candidate validation context is invalid")
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise ValueError("trigger candidate validation clock is invalid")
    age = now - candidate.received_at
    if age < timedelta(0):
        raise StaleTriggerCandidate("trigger candidate timestamp is in the future")
    if age > _MAX_AGE:
        raise StaleTriggerCandidate("trigger candidate expired")
    if candidate.identity != state.identity:
        raise StaleTriggerCandidate("trigger candidate identity changed")
    if candidate.config_version != state.config_version:
        raise StaleTriggerCandidate("trigger candidate config version changed")
    if candidate.position_version != state.position_version:
        raise StaleTriggerCandidate("trigger candidate position version changed")
    if candidate.quote_sequence < state.quote_sequence:
        raise StaleTriggerCandidate("trigger candidate sequence regressed")


__all__ = [
    "StaleTriggerCandidate",
    "TriggerCandidate",
    "TriggerCandidateState",
    "validate_candidate",
]
