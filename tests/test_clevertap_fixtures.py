"""The committed CleverTap fixtures hold no real values.

They started as real API responses, so each one must pass the check that
``capture.py`` runs before it writes a file. Needs no service.
"""

from __future__ import annotations

import importlib.util
import json
import pathlib

import pytest

FIXTURES = (
    pathlib.Path(__file__).resolve().parent.parent
    / "crates/quickhouse-core/tests/fixtures/clevertap"
)
PAGES = ["create_success", "page_1", "page_mid", "page_terminal"]


@pytest.fixture(scope="module")
def capture():
    spec = importlib.util.spec_from_file_location("clevertap_capture", FIXTURES / "capture.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("name", PAGES)
def test_a_committed_fixture_holds_only_placeholders(capture, name):
    doc = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    assert capture.leak_check(doc) == []


def test_every_page_fixture_is_checked():
    on_disk = {p.stem for p in FIXTURES.glob("*.json")} - {"capture"}
    assert on_disk == set(PAGES)


def test_a_record_keeps_its_shape_and_no_value(capture):
    record = {
        "ts": 20260830093015,
        "profile": {
            "name": "Someone",
            "profileData": {
                "username": "Someone Else",
                "userdob": "1990-01-01",
                "user_id": 1234567,
                "score": 0.25,
                "opted_in": True,
            },
            "events": {"Bought Coffee": {"count": 7, "first_seen": 1, "last_seen": None}},
        },
    }
    page = {"status": "success", "next_cursor": "real", "records": [record]}
    assert capture.leak_check(page) != []

    scrubbed = capture.scrub_page(page, {})
    assert scrubbed == {
        "status": "success",
        "next_cursor": "c1",
        "records": [
            {
                "ts": 20260830120000,
                "profile": {
                    "name": "REDACTED",
                    "profileData": {"field_1": "REDACTED", "field_2": "REDACTED", "field_3": 0},
                    "events": {"field_1": {"count": 0, "first_seen": 0, "last_seen": None}},
                },
            }
        ],
    }
    assert capture.leak_check(scrubbed) == []


@pytest.mark.parametrize(
    "leak",
    [
        {"profile": {"profileData": {"field_1": "Someone"}}},
        {"profile": {"profileData": {"username": "REDACTED"}}},
        {"profile": {"profileData": {"field_1": 1234567}}},
        {"ts": 20260830093015},
    ],
)
def test_a_leftover_value_or_name_is_refused(capture, leak):
    assert len(capture.leak_check({"status": "success", "records": [leak]})) == 1
