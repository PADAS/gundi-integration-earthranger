"""show_event_type, create_event_category and add_choice_options: what another integration needs,
besides create_event_type and update_event_type, to set up its event types on the site."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from erclient import AsyncERClient, ERClientException, VERSION_2_0
from erclient.er_errors import (
    ERClientBadRequest, ERClientNotFound, ERClientPermissionDenied, ERClientRateLimitExceeded,
)
from pydantic import ValidationError

from app.actions import handlers as handlers_module
from app.actions.configurations import AddChoiceOptionsConfig, CreateEventCategoryConfig, ShowEventTypeConfig
from app.actions.core import ExecutableActionMixin, GenericActionConfiguration
from app.actions.handlers import action_add_choice_options, action_create_event_category, action_show_event_type
from app.services import activity_logger as activity_logger_module
from app.services.errors import IntegrationAuthError, IntegrationBadResponseError

V2_ROOT = "https://er.example.org/api/v2.0"
FORM = {
    "json": {"type": "object", "properties": {"site_id": {"type": "string", "title": "Site ID"}}},
    "ui": {"fields": {"site_id": {"type": "TEXT"}}, "headers": {}, "order": [], "sections": {}},
}
CATEGORIES = [
    {"value": "monitoring", "display": "Monitoring", "is_active": True},
    {"value": "retired", "display": "Retired", "is_active": False},
]
LION = {"id": "c-1", "value": "lion", "display": "Lion", "is_active": True}
HYENA = {"id": "c-2", "value": "hyena", "display": "Hyena", "is_active": True}
DODO = {"id": "c-3", "value": "dodo", "display": "Dodo", "is_active": False}
SPECIES = {"field": "species", "options": [
    {"value": "lion", "display": "Lion", "ordernum": 1},
    {"value": "leopard", "display": "Leopard", "ordernum": 2},
    {"value": "cheetah", "display": "Cheetah"},
]}


@pytest.fixture(autouse=True)
def activity_log(mocker):
    """The activity log publishes to PubSub; record the calls instead."""
    return mocker.patch.object(activity_logger_module, "publish_event", AsyncMock())


@pytest.fixture
def site(mocker):
    """The EarthRanger client the handler gets."""
    instance = mocker.create_autospec(AsyncERClient, instance=True)
    instance._api_root.return_value = V2_ROOT
    instance.get_event_types.return_value = []
    instance.get_event_categories.return_value = [dict(cat) for cat in CATEGORIES]
    instance.post_event_category.return_value = {}
    instance._post.return_value = {}
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)
    return instance


def _posted(site):
    return [call.kwargs["payload"] for call in site._post.call_args_list]


# ----- show_event_type -----


def test_show_event_type_is_a_button_that_takes_a_value():
    assert issubclass(ShowEventTypeConfig, (GenericActionConfiguration, ExecutableActionMixin))
    assert list(ShowEventTypeConfig.schema()["properties"]) == ["value"]
    assert action_show_event_type.action_title == "Show Event Type"
    with pytest.raises(ValidationError):
        ShowEventTypeConfig(value="Not A Slug")


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [json.dumps(FORM), FORM])
async def test_event_type_is_shown_with_its_form_as_an_object(site, er_integration_v2_provider, stored):
    site._get.return_value = {
        "value": "olmoearth_detection", "display": "OlmoEarth Detection", "category": "monitoring",
        "geometry_type": "Polygon", "is_active": False, "schema": stored,
    }

    result = await action_show_event_type(er_integration_v2_provider, ShowEventTypeConfig(value="olmoearth_detection"))

    assert result == {
        "status": "found", "event_type": "olmoearth_detection", "display": "OlmoEarth Detection",
        "category": "monitoring", "geometry_type": "Polygon", "is_active": False, "form_schema": FORM,
    }
    # An inactive type is still the type, and the form has to be asked for.
    site._get.assert_awaited_once_with(
        "activity/eventtypes/olmoearth_detection", base_url=V2_ROOT,
        params={"include_inactive": True, "include_schema": True},
    )
    site._api_root.assert_called_with(VERSION_2_0)


@pytest.mark.asyncio
async def test_a_form_that_cannot_be_read_is_shown_as_none(site, er_integration_v2_provider):
    site._get.return_value = {"value": "odd", "display": "Odd", "schema": "{not json"}
    result = await action_show_event_type(er_integration_v2_provider, ShowEventTypeConfig(value="odd"))
    assert result["status"] == "found"
    assert result["form_schema"] is None


@pytest.mark.asyncio
async def test_missing_and_classic_event_types_are_told_apart(site, er_integration_v2_provider):
    site._get.side_effect = ERClientNotFound("not found", status_code=404)
    assert await action_show_event_type(er_integration_v2_provider, ShowEventTypeConfig(value="nowhere")) == {
        "status": "not_found", "event_type": "nowhere",
    }
    site.get_event_types.return_value = [
        {"value": "old_rep", "display": "Old", "category": {"value": "security"}, "is_active": True},
    ]
    result = await action_show_event_type(er_integration_v2_provider, ShowEventTypeConfig(value="old_rep"))
    assert result == {
        "status": "classic_event_type", "event_type": "old_rep", "display": "Old", "category": "security",
        "geometry_type": None, "is_active": True,
    }


# ----- create_event_category -----


def test_create_event_category_is_a_button_that_takes_a_value_and_a_name():
    assert issubclass(CreateEventCategoryConfig, (GenericActionConfiguration, ExecutableActionMixin))
    assert sorted(CreateEventCategoryConfig.schema()["required"]) == ["display", "value"]
    assert action_create_event_category.action_title == "Create Event Category"
    for bad in ({"value": "Has Space", "display": "x"}, {"value": "ok", "display": ""},
                {"value": "ok", "display": "x" * 101}):
        with pytest.raises(ValidationError):
            CreateEventCategoryConfig(**bad)


@pytest.mark.asyncio
async def test_missing_category_is_created_active(site, er_integration_v2_provider):
    result = await action_create_event_category(
        er_integration_v2_provider, CreateEventCategoryConfig(value="cmore_1", display="CMORE group 1"),
    )
    assert result == {"status": "created", "category": "cmore_1", "display": "CMORE group 1", "is_active": True}
    site.post_event_category.assert_awaited_once_with({"value": "cmore_1", "display": "CMORE group 1", "is_active": True})


@pytest.mark.asyncio
async def test_existing_category_is_reported_and_left_alone_even_when_inactive(site, er_integration_v2_provider):
    result = await action_create_event_category(
        er_integration_v2_provider, CreateEventCategoryConfig(value="retired", display="Another name"),
    )
    assert result == {"status": "already_exists", "category": "retired", "display": "Retired", "is_active": False}
    site.get_event_categories.assert_awaited_once_with(include_inactive=True)
    site.post_event_category.assert_not_awaited()


@pytest.mark.asyncio
async def test_category_refused_for_lack_of_permission_is_an_auth_error(site, er_integration_v2_provider):
    site.post_event_category.side_effect = ERClientPermissionDenied("no", status_code=403, response_body="secret detail")
    with pytest.raises(IntegrationAuthError) as raised:
        await action_create_event_category(
            er_integration_v2_provider, CreateEventCategoryConfig(value="cmore_1", display="CMORE group 1"),
        )
    assert "secret detail" not in str(raised.value)


# ----- add_choice_options -----


def test_add_choice_options_is_a_button_whose_options_are_pasted_as_text():
    assert issubclass(AddChoiceOptionsConfig, (GenericActionConfiguration, ExecutableActionMixin))
    schema = AddChoiceOptionsConfig.schema()
    assert sorted(schema["required"]) == ["field", "options"]
    assert schema["properties"]["options"]["type"] == "string"
    assert "items" not in schema["properties"]["options"]
    assert AddChoiceOptionsConfig.ui_schema()["options"]["ui:widget"] == "textarea"
    assert action_add_choice_options.action_title == "Add Choice Options"
    as_text = AddChoiceOptionsConfig(field="species", options=json.dumps(SPECIES["options"]))
    assert as_text.options == AddChoiceOptionsConfig(**SPECIES).options
    assert as_text.dry_run is False


@pytest.mark.parametrize("options", [
    [], "not json", '{"value": "lion"}', [{"value": "lion"}],
    [{"value": "lion", "display": "Lion"}, {"value": "lion", "display": "Lion again"}],
])
def test_unusable_options_are_refused(options):
    with pytest.raises(ValidationError):
        AddChoiceOptionsConfig(field="species", options=options)


@pytest.mark.asyncio
async def test_only_missing_options_are_added_and_the_sites_own_are_named(site, er_integration_v2_provider):
    site._get.return_value = {"results": [LION, HYENA, DODO], "next": None}

    result = await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))

    assert result == {
        "status": "ok", "field": "species", "dry_run": False, "added": ["leopard", "cheetah"],
        # hyena is the site's own and active; the inactive dodo is not worth a mention.
        "already_present": 1, "stale": ["hyena"], "refused": [], "not_attempted": 0,
    }
    assert _posted(site) == [
        {"model": "activity.event", "field": "species", "value": "leopard", "display": "Leopard",
         "is_active": True, "ordernum": 2},
        {"model": "activity.event", "field": "species", "value": "cheetah", "display": "Cheetah", "is_active": True},
    ]
    assert site._get.await_args.kwargs["params"]["model"] == "activity.event"
    assert site._get.await_args.kwargs["params"]["field"] == "species"


@pytest.mark.asyncio
async def test_an_inactive_option_is_not_added_again(site, er_integration_v2_provider):
    site._get.return_value = [DODO]
    config = AddChoiceOptionsConfig(field="species", options=[{"value": "dodo", "display": "Dodo"}])
    result = await action_add_choice_options(er_integration_v2_provider, config)
    assert (result["added"], result["already_present"]) == ([], 1)
    site._post.assert_not_awaited()


@pytest.mark.asyncio
async def test_every_page_of_a_long_list_is_read(site, er_integration_v2_provider):
    site._get.side_effect = [
        {"results": [LION], "next": "https://er.example.org/api/v1.0/choices?page=2"},
        {"results": [{"value": "leopard", "display": "Leopard"}], "next": None},
    ]
    result = await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    assert result["added"] == ["cheetah"]
    assert [call.kwargs["params"]["page"] for call in site._get.await_args_list] == [1, 2]


@pytest.mark.asyncio
async def test_a_list_the_site_has_never_seen_is_an_empty_one(site, er_integration_v2_provider):
    site._get.side_effect = ERClientBadRequest(
        "bad", status_code=400,
        response_body='{"field": ["Select a valid choice. species is not one of the available choices."]}',
    )
    result = await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    assert result["added"] == ["lion", "leopard", "cheetah"]


@pytest.mark.asyncio
async def test_preview_names_what_would_be_added_and_writes_nothing(site, er_integration_v2_provider):
    site._get.return_value = [LION]
    result = await action_add_choice_options(
        er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES, dry_run=True),
    )
    assert result["dry_run"] is True
    assert result["added"] == ["leopard", "cheetah"]
    site._post.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refused_option_is_reported_with_the_reason_and_the_rest_are_added(site, er_integration_v2_provider):
    site._get.return_value = [LION]
    site._post.side_effect = [
        ERClientBadRequest("bad", status_code=400, response_body='{"display": ["Too long."], "token": "abc123"}'),
        {},
    ]
    result = await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    assert result["status"] == "refused"
    assert result["added"] == ["cheetah"]
    assert result["not_attempted"] == 0
    [refusal] = result["refused"]
    assert (refusal["value"], refusal["status_code"]) == ("leopard", 400)
    assert "Too long." in refusal["error"]
    assert "abc123" not in refusal["error"]


@pytest.mark.asyncio
async def test_a_list_refused_three_options_running_is_given_up_on(site, er_integration_v2_provider):
    site._get.return_value = []
    site._post.side_effect = ERClientException("unprocessable", status_code=422, response_body="x" * 5000)
    options = [{"value": f"v{i}", "display": f"V{i}"} for i in range(5)]
    result = await action_add_choice_options(
        er_integration_v2_provider, AddChoiceOptionsConfig(field="species", options=options),
    )
    assert [r["value"] for r in result["refused"]] == ["v0", "v1", "v2"]
    assert result["not_attempted"] == 2
    assert site._post.await_count == 3
    assert all(len(r["error"]) <= 500 for r in result["refused"])


@pytest.mark.asyncio
async def test_an_option_added_by_someone_else_meanwhile_counts_as_present(site, er_integration_v2_provider):
    site._get.return_value = [LION]
    # EarthRanger answers 409 for a duplicate; erclient files every 409 under rate limiting.
    site._post.side_effect = [ERClientRateLimitExceeded("conflict", status_code=409), {}]
    result = await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    assert (result["status"], result["added"], result["already_present"]) == ("ok", ["cheetah"], 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, expected", [
    (ERClientPermissionDenied("no", status_code=403), IntegrationAuthError),
    (ERClientException("boom", status_code=500), IntegrationBadResponseError),
])
async def test_a_failure_that_is_not_about_the_option_stops_the_action(site, er_integration_v2_provider, failure, expected):
    site._get.return_value = []
    site._post.side_effect = failure
    with pytest.raises(expected):
        await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    assert site._post.await_count == 1


@pytest.mark.asyncio
async def test_a_list_too_long_to_read_stops_the_action_before_anything_is_added(site, er_integration_v2_provider, mocker):
    mocker.patch.object(handlers_module, "_CHOICE_PAGES_AT_MOST", 2)
    site._get.return_value = {"results": [LION], "next": "more"}
    with pytest.raises(IntegrationBadResponseError):
        await action_add_choice_options(er_integration_v2_provider, AddChoiceOptionsConfig(**SPECIES))
    site._post.assert_not_awaited()
