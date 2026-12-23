"""The paths through the state machine, read from its definition. No AWS needed."""
import json
from pathlib import Path

import pytest

STATES = json.loads((Path(__file__).parent.parent / "step_functions" / "state_machine.json").read_text())["States"]


def matches(rule: dict, data: dict) -> bool:
    if "And" in rule:
        return all(matches(part, data) for part in rule["And"])
    if "Or" in rule:
        return any(matches(part, data) for part in rule["Or"])
    value = data
    for name in rule["Variable"][2:].split("."):
        value = value[name]
    if "StringEquals" in rule:
        return value == rule["StringEquals"]
    if "BooleanEquals" in rule:
        return value is rule["BooleanEquals"]
    return value < rule["NumericLessThan"]


def choose(state: str, data: dict) -> str:
    for rule in STATES[state]["Choices"]:
        if matches(rule, data):
            return rule["Next"]
    return STATES[state]["Default"]


def test_every_target_exists_and_every_state_is_used():
    targets = {"LakehouseEtl"}
    for state in STATES.values():
        for part in [state, *state.get("Choices", []), *state.get("Catch", [])]:
            targets |= {part[key] for key in ("Next", "Default") if key in part}
    assert targets == set(STATES)


@pytest.mark.parametrize("status, attempt, expected", [
    ("STARTING", 1, "WaitForEtl"), ("RUNNING", 1, "WaitForEtl"), ("SUCCEEDED", 1, "ReadDataQualityReport"),
    ("FAILED", 1, "LakehouseEtl"), ("FAILED", 2, "NotifyPipelineFailure"), ("TIMEOUT", 2, "NotifyPipelineFailure"),
])
def test_the_glue_job_is_retried_once(status, attempt, expected):
    assert choose("EtlFinished", {"etlRun": {"State": status}, "etl": {"Attempt": attempt}}) == expected


@pytest.mark.parametrize("status, expected", [
    ("STARTED", "WaitForLoad"), ("FINISHED", "DbtBuild"), ("FAILED", "NotifyPipelineFailure"), ("ABORTED", "NotifyPipelineFailure"),
])
def test_dbt_starts_only_after_the_load(status, expected):
    assert choose("LoadFinished", {"load": {"Status": status}}) == expected


def test_a_blocked_file_never_reaches_the_load():
    assert choose("DataQualityGate", {"dq": {"report": {"pass": False}}}) == "NotifyDataQualityFailure"
    assert choose("DataQualityGate", {"dq": {"report": {"pass": True}}}) == "LoadRedshift"
