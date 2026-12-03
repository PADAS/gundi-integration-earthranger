import pytest

from app.actions.configurations import SyncEventsConfig, SyncObservationsConfig

RECORD = [{
    "inbound_id": "3f2c9a10", "name": "Sitea to Siteb – events", "type_slug": "er2er",
    "url": "https://example.org/inbound/3f2c9a10", "migrated_at": "2026-12-09T14:20:00Z",
    "settings": {"token": "[redacted]", "state": {"update_schema": True}},
}]


@pytest.mark.parametrize("model", [SyncEventsConfig, SyncObservationsConfig])
def test_v1_origin_is_hidden_and_flagged_for_the_portal(model):
    ui = model.ui_schema()
    assert ui["v1_origin"] == {"ui:widget": "hidden"}
    assert ui["gundi:v1_origin"] == {"field": "v1_origin", "title": "Gundi v1 origin"}
    assert "gundi:raw_view" not in ui


@pytest.mark.parametrize("model", [SyncEventsConfig, SyncObservationsConfig])
def test_new_routes_have_no_v1_origin(model):
    assert model.parse_obj({}).v1_origin is None


@pytest.mark.parametrize("model", [SyncEventsConfig, SyncObservationsConfig])
def test_a_migrated_routes_v1_origin_is_kept_as_saved(model):
    assert model.parse_obj({"v1_origin": RECORD}).dict()["v1_origin"] == RECORD
