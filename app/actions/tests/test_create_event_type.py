"""create_event_type: add an event type to the site unless it is already there."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from erclient import AsyncERClient, VERSION_2_0
from erclient.er_errors import ERClientNotFound, ERClientPermissionDenied
from pydantic import ValidationError

from app.actions import handlers as handlers_module
from app.actions.configurations import CreateEventTypeConfig, EMPTY_EVENT_FORM
from app.actions.core import ExecutableActionMixin, GenericActionConfiguration
from app.actions.handlers import action_create_event_type
from app.services import activity_logger as activity_logger_module
from app.services.errors import IntegrationAuthError, IntegrationConfigurationError, IntegrationError

FORM = {
    "json": {"type": "object", "properties": {"site_id": {"type": "string", "title": "Site ID"}}},
    "ui": {"fields": {"site_id": {"type": "TEXT"}}, "headers": {}, "order": [], "sections": {}},
}
WANTED = {
    "value": "olmoearth_detection",
    "display": "OlmoEarth Detection",
    "category": "monitoring",
    "geometry_type": "Polygon",
    "icon": "generic_rep",
    "form_schema": FORM,
}
V2_ROOT = "https://er.example.org/api/v2.0"
CATEGORIES = [{"value": "monitoring", "display": "Monitoring"}, {"value": "security", "display": "Security"}]


@pytest.fixture(autouse=True)
def activity_log(mocker):
    """The activity log publishes to PubSub; record the calls instead."""
    return mocker.patch.object(activity_logger_module, "publish_event", AsyncMock())


@pytest.fixture
def site(mocker):
    """The EarthRanger client the handler gets: a site with no such event type."""
    instance = mocker.create_autospec(AsyncERClient, instance=True)
    instance._api_root.return_value = V2_ROOT
    instance._get.side_effect = ERClientNotFound("not found", status_code=404)
    instance.get_event_types.return_value = []
    instance.get_event_categories.return_value = CATEGORIES
    instance.post_event_type.return_value = {}
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)
    return instance


def test_action_is_a_button_whose_category_comes_from_the_site():
    assert issubclass(CreateEventTypeConfig, (GenericActionConfiguration, ExecutableActionMixin))
    schema = CreateEventTypeConfig.schema()
    assert sorted(schema["required"]) == ["category", "display", "value"]
    # The form is pasted as text; the portal has no editor for a nested object.
    assert schema["properties"]["form_schema"]["type"] == "string"
    ui = CreateEventTypeConfig.ui_schema()
    assert ui["category"]["gundi:reference"]["action"] == "list_event_categories"
    assert ui["form_schema"]["ui:widget"] == "textarea"
    assert action_create_event_type.action_title == "Create Event Type"


def test_form_is_taken_as_an_object_or_as_text_and_defaults_to_no_fields():
    assert CreateEventTypeConfig.parse_obj(WANTED).form_schema == FORM
    as_text = CreateEventTypeConfig.parse_obj({**WANTED, "form_schema": json.dumps(FORM)})
    assert as_text.form_schema == FORM
    for empty in ({}, {"form_schema": ""}, {"form_schema": None}):
        bare = CreateEventTypeConfig.parse_obj({**{k: v for k, v in WANTED.items() if k != "form_schema"}, **empty})
        assert bare.form_schema == EMPTY_EVENT_FORM
        assert bare.geometry_type.value == "Polygon"


@pytest.mark.parametrize(
    "change",
    [
        {"value": "Has Spaces"},
        {"value": ""},
        {"display": ""},
        {"category": ""},
        {"geometry_type": "Line"},
        {"default_priority": 50},
        {"form_schema": "not json"},
        {"form_schema": {"json": {}}},
    ],
)
def test_unusable_definitions_are_refused(change):
    with pytest.raises(ValidationError):
        CreateEventTypeConfig.parse_obj({**WANTED, **change})


@pytest.mark.asyncio
async def test_missing_event_type_is_created(site, er_integration_v2_provider):
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "created",
        "event_type": "olmoearth_detection",
        "category": "monitoring",
        "geometry_type": "Polygon",
        "is_active": True,
    }
    (call,) = site.post_event_type.await_args_list
    posted = call.args[0]
    assert call.kwargs == {"version": VERSION_2_0}
    assert {k: v for k, v in posted.items() if k != "schema"} == {
        "value": "olmoearth_detection",
        "display": "OlmoEarth Detection",
        "category": "monitoring",
        "geometry_type": "Polygon",
        "default_priority": 0,
        "default_state": "active",
        "is_active": True,
        "icon": "generic_rep",
    }
    assert json.loads(posted["schema"]) == FORM  # the v2 API takes the form as a string


@pytest.mark.asyncio
async def test_icon_is_left_to_earthranger_when_not_given(site, er_integration_v2_provider):
    config = CreateEventTypeConfig.parse_obj({**WANTED, "icon": None})
    await action_create_event_type(er_integration_v2_provider, config)
    assert "icon" not in site.post_event_type.await_args.args[0]


@pytest.mark.asyncio
async def test_existing_event_type_is_reported_and_left_alone(site, er_integration_v2_provider):
    site._get.side_effect = None
    site._get.return_value = {
        "value": "olmoearth_detection", "category": "security", "geometry_type": "Point",
        "is_active": True,
    }
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "already_exists",
        "event_type": "olmoearth_detection",
        "category": "security",
        "geometry_type": "Point",
        "is_active": True,
    }
    site.post_event_type.assert_not_awaited()
    site.get_event_categories.assert_not_awaited()


@pytest.mark.asyncio
async def test_inactive_event_type_counts_as_existing_and_stays_inactive(site, er_integration_v2_provider):
    """EarthRanger answers 404 for an inactive v2 type unless inactive types are
    asked for, and refuses a second type with its value."""
    inactive = {"value": "olmoearth_detection", "category": "monitoring", "geometry_type": "Polygon",
                "is_active": False}

    async def lookup(path, base_url=None, params=None):
        if (params or {}).get("include_inactive"):
            return inactive
        raise ERClientNotFound("not found", status_code=404)

    site._get.side_effect = lookup
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "already_exists",
        "event_type": "olmoearth_detection",
        "category": "monitoring",
        "geometry_type": "Polygon",
        "is_active": False,  # so the caller can say the type needs activating
    }
    site._get.assert_awaited_once_with(
        "activity/eventtypes/olmoearth_detection", base_url=V2_ROOT, params={"include_inactive": True}
    )
    site.post_event_type.assert_not_awaited()
    site.patch_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_classic_event_type_with_the_value_counts_as_existing(site, er_integration_v2_provider):
    """The v2 API answers 404 for a classic (v1) type, but EarthRanger refuses a
    second type with its value."""
    site.get_event_types.return_value = [
        {"value": "other_rep", "category": {"value": "security"}},
        {"value": "olmoearth_detection", "category": {"value": "monitoring", "display": "Monitoring"}},
    ]
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert (result["status"], result["category"], result["geometry_type"]) == ("already_exists", "monitoring", None)
    assert result["is_active"] is None  # a record without the field


@pytest.mark.asyncio
async def test_active_classic_event_type_is_reported_with_what_earthranger_gives(site, er_integration_v2_provider):
    """EarthRanger's classic listing gives the geometry and the active state."""
    site.get_event_types.return_value = [
        {"value": "olmoearth_detection", "category": {"value": "monitoring"}, "geometry_type": "Point",
         "is_active": True},
    ]
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert result == {
        "status": "already_exists",
        "event_type": "olmoearth_detection",
        "category": "monitoring",
        "geometry_type": "Point",
        "is_active": True,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, active", [({"is_active": False}, False), ({"value": "x"}, True), (None, True)])
async def test_created_event_type_reports_the_state_earthranger_saved(site, er_integration_v2_provider, answer, active):
    site.post_event_type.return_value = answer
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert (result["status"], result["is_active"]) == ("created", active)


@pytest.mark.asyncio
async def test_inactive_classic_event_type_is_reported_as_inactive(site, er_integration_v2_provider):
    site.get_event_types.return_value = [
        {"value": "olmoearth_detection", "category": {"value": "monitoring"}, "is_active": False},
    ]
    result = await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert (result["status"], result["is_active"]) == ("already_exists", False)
    site.post_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_unknown_category_is_refused_before_anything_is_created(site, er_integration_v2_provider):
    config = CreateEventTypeConfig.parse_obj({**WANTED, "category": "wildlife"})
    with pytest.raises(IntegrationConfigurationError, match="monitoring, security"):
        await action_create_event_type(er_integration_v2_provider, config)
    site.post_event_type.assert_not_awaited()


@pytest.mark.asyncio
async def test_refusal_from_earthranger_is_reported_without_its_response_body(site, er_integration_v2_provider):
    site.post_event_type.side_effect = ERClientPermissionDenied(
        "ER said no", status_code=403, response_body="secret-body"
    )
    with pytest.raises(IntegrationError) as raised:
        await action_create_event_type(er_integration_v2_provider, CreateEventTypeConfig.parse_obj(WANTED))
    assert isinstance(raised.value, (IntegrationAuthError, IntegrationConfigurationError))
    assert "secret-body" not in str(raised.value)
