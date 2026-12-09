"""update_event_type: replace the display name and the form of an event type the site has."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from erclient import AsyncERClient, VERSION_2_0
from erclient.er_errors import ERClientNotFound, ERClientPermissionDenied
from pydantic import ValidationError

from app.actions import handlers as handlers_module
from app.actions.configurations import CreateEventTypeConfig, EMPTY_EVENT_FORM, UpdateEventTypeConfig
from app.actions.core import ExecutableActionMixin, GenericActionConfiguration
from app.actions.handlers import action_update_event_type
from app.services import activity_logger as activity_logger_module
from app.services.errors import IntegrationAuthError, IntegrationConfigurationError, IntegrationError

FORM = {
    "readonly": True,
    "json": {"type": "object", "properties": {"site_id": {"type": "string", "title": "Site ID"}}},
    "ui": {"fields": {"site_id": {"type": "TEXT"}}, "headers": {}, "order": [], "sections": {}},
}
WANTED = {"value": "olmoearth_detection", "display": "OlmoEarth Detection", "form_schema": FORM}
V2_ROOT = "https://er.example.org/api/v2.0"
EXISTING = {
    "value": "olmoearth_detection", "display": "Old name", "category": "security", "geometry_type": "Polygon",
    "is_active": True,
}


@pytest.fixture(autouse=True)
def activity_log(mocker):
    """The activity log publishes to PubSub; record the calls instead."""
    return mocker.patch.object(activity_logger_module, "publish_event", AsyncMock())


@pytest.fixture
def site(mocker):
    """The EarthRanger client the handler gets: a site that has the event type."""
    instance = mocker.create_autospec(AsyncERClient, instance=True)
    instance._api_root.return_value = V2_ROOT
    instance._get.return_value = dict(EXISTING)
    instance.get_event_types.return_value = []
    instance.patch_event_type.return_value = None
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)
    return instance


def test_action_is_a_button_that_takes_the_value_the_name_and_the_form():
    assert issubclass(UpdateEventTypeConfig, (GenericActionConfiguration, ExecutableActionMixin))
    schema = UpdateEventTypeConfig.schema()
    assert sorted(schema["required"]) == ["display", "value"]
    assert sorted(schema["properties"]) == ["display", "form_schema", "value"]
    assert schema["properties"]["form_schema"]["type"] == "string"
    assert UpdateEventTypeConfig.ui_schema()["form_schema"]["ui:widget"] == "textarea"
    assert action_update_event_type.action_title == "Update Event Type"


def test_create_event_type_keeps_its_settings():
    schema = CreateEventTypeConfig.schema()
    assert sorted(schema["required"]) == ["category", "display", "value"]
    assert sorted(schema["properties"]) == [
        "category", "default_priority", "display", "form_schema", "geometry_type", "icon", "value",
    ]


def test_form_is_taken_as_an_object_or_as_text_and_defaults_to_no_fields():
    assert UpdateEventTypeConfig.parse_obj(WANTED).form_schema == FORM
    assert UpdateEventTypeConfig.parse_obj({**WANTED, "form_schema": json.dumps(FORM)}).form_schema == FORM
    assert UpdateEventTypeConfig.parse_obj({**WANTED, "form_schema": ""}).form_schema == EMPTY_EVENT_FORM


@pytest.mark.parametrize(
    "change",
    [{"value": "Has Spaces"}, {"display": ""}, {"form_schema": "not json"}, {"form_schema": {"json": {}}}],
)
def test_unusable_definitions_are_refused(change):
    with pytest.raises(ValidationError):
        UpdateEventTypeConfig.parse_obj({**WANTED, **change})


@pytest.mark.asyncio
async def test_existing_event_type_gets_the_name_and_the_form_and_nothing_else(site, er_integration_v2_provider):
    result = await action_update_event_type(er_integration_v2_provider, UpdateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "updated",
        "event_type": "olmoearth_detection",
        "category": "security",
        "geometry_type": "Polygon",
        "is_active": True,
    }
    site._get.assert_awaited_once_with(
        "activity/eventtypes/olmoearth_detection", base_url=V2_ROOT, params={"include_inactive": True}
    )
    (call,) = site.patch_event_type.await_args_list
    patched = call.args[0]
    assert call.kwargs == {"version": VERSION_2_0}
    # The category, geometry, icon, priority and active state are not sent, so EarthRanger keeps them.
    assert sorted(patched) == ["display", "schema", "value"]
    assert (patched["value"], patched["display"]) == ("olmoearth_detection", "OlmoEarth Detection")
    # The v2 API takes the form as a string, and lifts a `readonly` key at its top onto the event type.
    assert json.loads(patched["schema"]) == FORM
    site.post_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_inactive_event_type_is_updated_and_stays_inactive(site, er_integration_v2_provider):
    site._get.return_value = {**EXISTING, "is_active": False}
    result = await action_update_event_type(er_integration_v2_provider, UpdateEventTypeConfig.parse_obj(WANTED))
    assert (result["status"], result["is_active"]) == ("updated", False)
    assert "is_active" not in site.patch_event_type.await_args.args[0]


@pytest.mark.asyncio
async def test_missing_event_type_is_reported_and_not_created(site, er_integration_v2_provider):
    site._get.side_effect = ERClientNotFound("not found", status_code=404)
    result = await action_update_event_type(er_integration_v2_provider, UpdateEventTypeConfig.parse_obj(WANTED))
    assert result == {"status": "not_found", "event_type": "olmoearth_detection"}
    site.patch_event_type.assert_not_awaited()
    site.post_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_classic_event_type_is_reported_and_left_alone(site, er_integration_v2_provider):
    """The v2 API cannot address a classic (v1) type, and its form is in another format."""
    site._get.side_effect = ERClientNotFound("not found", status_code=404)
    site.get_event_types.return_value = [
        {"value": "olmoearth_detection", "category": {"value": "monitoring"}, "geometry_type": "Point",
         "is_active": True},
    ]
    result = await action_update_event_type(er_integration_v2_provider, UpdateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "classic_event_type",
        "event_type": "olmoearth_detection",
        "category": "monitoring",
        "geometry_type": "Point",
        "is_active": True,
    }
    site.patch_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_refusal_from_earthranger_is_reported_without_its_response_body(site, er_integration_v2_provider):
    site.patch_event_type.side_effect = ERClientPermissionDenied(
        "ER said no", status_code=403, response_body="secret-body"
    )
    with pytest.raises(IntegrationError) as raised:
        await action_update_event_type(er_integration_v2_provider, UpdateEventTypeConfig.parse_obj(WANTED))
    assert isinstance(raised.value, (IntegrationAuthError, IntegrationConfigurationError))
    assert "secret-body" not in str(raised.value)
