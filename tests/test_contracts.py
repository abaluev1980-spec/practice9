import copy

import pytest

from pipeline.contracts import EmptyInput, SchemaError, validate_clean, validate_source
from pipeline.transform import normalize


@pytest.fixture
def payload():
    return {"schema_version": 1, "dataset": "hetrec2011-lastfm-2k",
            "artists": [{"artist_id": 1, "name": "  A   B "}, {"artist_id": 2, "name": "C"}],
            "events": [{"user_id": 1, "artist_id": 1, "plays": 10}]}


def test_missing_column_names_field(payload):
    del payload["events"][0]["plays"]
    with pytest.raises(SchemaError, match="plays"):
        normalize(payload)


@pytest.mark.parametrize("value", ["10", True, 1.5, None])
def test_no_silent_type_coercion(payload, value):
    payload["events"][0]["plays"] = value
    with pytest.raises(SchemaError, match="plays"):
        validate_source(payload)


def test_empty_is_not_success(payload):
    payload["events"] = []
    with pytest.raises(EmptyInput):
        normalize(payload)


def test_quarantine_duplicates_and_conservation(payload):
    payload["events"] += [{"user_id": 1, "artist_id": 1, "plays": 20},
                          {"user_id": 2, "artist_id": 2, "plays": -1},
                          {"user_id": 3, "artist_id": 99, "plays": 8}]
    original = copy.deepcopy(payload)
    clean, rejected, duplicates = normalize(payload)
    assert clean["events"] == [{"user_id": 1, "artist_id": 1, "plays": 20}]
    assert clean["artists"] == [{"artist_id": 1, "name": "A B"}]
    assert {q["reason"] for q in rejected} == {"plays_out_of_range", "unknown_artist"}
    assert len(payload["events"]) == len(clean["events"]) + len(rejected) + duplicates
    assert payload == original
    validate_clean(clean)


def test_output_rejects_duplicate_key(payload):
    payload["events"].append(dict(payload["events"][0]))
    with pytest.raises(SchemaError):
        validate_clean(payload)


def test_large_identifier_is_quarantined_before_postgres(payload):
    payload["events"].append({"user_id": 2**40, "artist_id": 1, "plays": 3})
    clean, rejected, _ = normalize(payload)
    assert len(clean["events"]) == 1
    assert rejected[0]["reason"] == "id_out_of_range"
