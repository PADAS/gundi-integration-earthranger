import json

import pytest
import httpx
from erclient import ERClientException, ERClientPermissionDenied
from erclient.er_errors import ERClientBadCredentials
from gundi_core.events import LogLevel

from app.conftest import async_return
from app.services.action_runner import execute_action
from app.actions.configurations import PullEventsConfig, PullObservationsConfig

import asyncio as _asyncio


def async_return_local(result):
    f = _asyncio.Future()
    f.set_result(result)
    return f


@pytest.mark.parametrize("config_cls", [PullEventsConfig, PullObservationsConfig])
def test_pull_actions_default_run_on_schedule_off(config_cls):
    # This integration is most often used only as a destination, so scheduled
    # pulling must be opt-in: run_on_schedule defaults False and an operator
    # enables it explicitly on real source integrations.
    config = config_cls(start_datetime="2024-01-01T00:00:00Z")
    assert config.run_on_schedule is False
    enabled = config_cls(start_datetime="2024-01-01T00:00:00Z", run_on_schedule=True)
    assert enabled.run_on_schedule is True


def test_pull_events_config_attachments_flag_defaults_off():
    from app.actions.configurations import PullEventsConfig

    config = PullEventsConfig(start_datetime="2026-01-01T00:00:00Z")
    assert config.include_attachments is False

    config = PullEventsConfig(
        start_datetime="2026-01-01T00:00:00Z", include_attachments=True
    )
    assert config.include_attachments is True


@pytest.mark.asyncio
async def test_execute_auth_action_with_valid_credentials(
        mocker, mock_gundi_client_v2, mock_erclient_class, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_provider
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="auth"
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert mock_erclient_class.return_value.get_me.called
    assert response.get("valid_credentials") == True
    assert response.get("connected_as") == "Gundi Service Account (gundi_serviceaccount)"


@pytest.mark.parametrize(
    "mock_erclient_class_with_error",
    [
        "er_401_exception",
        "er_500_exception",
        "er_generic_exception",
        "er_connect_error",
        "er_read_timeout_error",
    ],
    indirect=["mock_erclient_class_with_error"])
@pytest.mark.asyncio
async def test_execute_auth_action_with_invalid_credentials(
        mocker, mock_gundi_client_v2, er_integration_v2_provider,
        mock_publish_event, mock_erclient_class_with_error, mock_config_manager_er_provider
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class_with_error)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="auth"
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert mock_erclient_class_with_error.return_value.get_me.called
    assert response.get("valid_credentials") == False
    assert "error" in response


def _auth_client_raising(mocker, exc):
    """Patch AsyncERClient in handlers with a client whose get_me raises exc."""
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module

    instance = MagicMock()
    instance.get_me = AsyncMock(side_effect=exc)
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)


@pytest.mark.asyncio
async def test_auth_action_error_text_does_not_echo_the_site_url(er_integration_v2_provider):
    """action_auth reports failures inside a normal result, so nothing in the
    runner redacts them; on the ephemeral path the draft URL (which may carry
    a token in its path or query) came straight back to the caller."""
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    integration = er_integration_v2_provider.copy(update={"base_url": "gundi-er.pamdas.org/?token=SECRET"})
    response = await action_auth(integration, AuthenticateConfig(token="abc123"))

    assert response["valid_credentials"] is False
    assert response["error"] == "Site URL is empty or invalid."
    assert "SECRET" not in response["error"]


@pytest.mark.parametrize(
    "exc,expected",
    [
        (ERClientBadCredentials("nope", status_code=401, response_body="secret-body"), "EarthRanger rejected the credentials"),
        # A status-less plain ERClientException is erclient's network branch
        # (the only status-less raise a handler can reach), whatever the text.
        (ERClientException("Failed to GET ... 500 from ER. Message: secret-body"), "EarthRanger could not be reached"),
        (httpx.ConnectError("[Errno -3] Temporary failure in name resolution"), "EarthRanger could not be reached"),
        # erclient raises plain ERClientException for network failures inside _call.
        (ERClientException("Request to ER failed: [Errno 61] Connection refused"), "EarthRanger could not be reached"),
    ],
)
@pytest.mark.asyncio
async def test_auth_action_reports_er_failures_with_fixed_text(mocker, er_integration_v2_provider, exc, expected):
    """str(ERClientException) carries ER's response body and httpx errors carry
    the request; both used to be returned verbatim. The same fixed messages the
    reference actions use keep the result actionable without echoing either."""
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    _auth_client_raising(mocker, exc)
    response = await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    assert response["valid_credentials"] is False
    assert response["error"].startswith(expected)
    assert "secret-body" not in response["error"] and "name resolution" not in response["error"]


@pytest.mark.asyncio
async def test_execute_pull_events_action(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        events_batch_one, events_batch_two, mock_publish_event, mock_gundi_client_v2_class,
        mock_config_manager_er_provider
):
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)
    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events"
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert mock_state_manager.get_state.called
    assert mock_state_manager.set_state.called
    assert mock_erclient_class.return_value.get_events.called
    # One post_events per event now (per-event state lookup) — was batched before GUNDI-5386.
    total = len(events_batch_one) + len(events_batch_two)
    assert mock_gundi_sensors_client_class.return_value.post_events.call_count == total
    assert response == {
        "events_extracted": total,
        "events_updated": 0,
        "updates_emitted": 0,
        "events_skipped_unchanged": 0,
        "attachments_forwarded": 0,
    }


@pytest.mark.asyncio
async def test_execute_pull_observations_action(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        observations_batch_one, observations_batch_two, mock_publish_event, mock_gundi_client_v2_class,
        mock_config_manager_er_provider
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)
    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
        # Pin the window to the config's start/end: the mocked last_execution
        # (2023-11-17) is later than the config end_datetime (2023-11-10), which
        # would otherwise yield an empty backfill window.
        config_overrides={"force_run_since_start": True},
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert mock_state_manager.get_state.called
    assert mock_state_manager.set_state.called
    assert mock_erclient_class.return_value.get_observations.called
    assert mock_gundi_sensors_client_class.return_value.post_observations.call_count == 2
    assert response == {
        "status": "complete",
        "observations_extracted": len(observations_batch_one) + len(observations_batch_two),
        "units_failed": 0,
        "filter_active": False,
        "sources_resolved": None,
    }


@pytest.mark.asyncio
async def test_execute_auth_action_with_invalid_url(
        mocker, mock_gundi_client_v2, mock_erclient_class,
        er_integration_v2_with_empty_url, mock_publish_event, mock_config_manager_er_provider
):
    mock_config_manager_er_provider.get_integration_details.return_value = async_return(
        er_integration_v2_with_empty_url
    )
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_with_empty_url.id),
        action_id="auth"
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert not mock_erclient_class.return_value.get_me.called
    assert response.get("valid_credentials") == False
    assert "error" in response


@pytest.mark.asyncio
async def test_execute_auth_action_with_empty_token(
        mocker, mock_gundi_client_v2, mock_erclient_class,
        er_integration_v2_provider, mock_publish_event, mock_config_manager_er_provider
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="auth",
        config_overrides={
            "authentication_type": "token",
            "token": ""
        }
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert not mock_erclient_class.return_value.get_me.called
    assert response.get("valid_credentials") == False
    assert "error" in response


@pytest.mark.asyncio
async def test_execute_auth_action_with_empty_user(
        mocker, mock_gundi_client_v2, mock_erclient_class,
        er_integration_v2_provider, mock_publish_event, mock_config_manager_er_provider
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="auth",
        config_overrides={
            "authentication_type": "username_password",
            "username": "",
            "password": "password"
        }
    )

    assert mock_config_manager_er_provider.get_integration_details.called
    assert not mock_erclient_class.return_value.get_me.called
    assert response.get("valid_credentials") == False
    assert "error" in response


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_default_config(
        mocker, mock_gundi_client_v2, mock_erclient_class, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination, expected_permissions_result_with_default_config
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions"
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class.return_value
    assert mock_erclient.get_me.called
    assert mock_erclient.get_event_types.called
    assert mock_erclient.get_subjectgroups.called
    assert "ui" in response
    ui_settings = response.get("ui", {})
    assert ui_settings.get("widget") == "DynamicJSONCard"
    permissions = response.get("data", {})
    # New copy-paste fields are asserted in test_show_permissions_surfaces_raw_slugs_and_uuids.
    for k in ("Event Type Slugs", "Event Category Slugs", "Subject Group UUIDs"):
        assert k in permissions
        permissions.pop(k)
    assert permissions == expected_permissions_result_with_default_config


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_include_subjects_from_subgroups_true(
        mocker, mock_gundi_client_v2, mock_erclient_class, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination, expected_permissions_result_with_default_config
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions",
        config_overrides={
            "include_subjects_from_subgroups_in_parent": True
        }
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class.return_value
    assert mock_erclient.get_me.called
    assert mock_erclient.get_event_types.called
    assert mock_erclient.get_subjectgroups.called
    assert "ui" in response
    ui_settings = response.get("ui", {})
    assert ui_settings.get("widget") == "DynamicJSONCard"
    permissions = response.get("data", {})
    # New copy-paste fields are asserted in test_show_permissions_surfaces_raw_slugs_and_uuids.
    for k in ("Event Type Slugs", "Event Category Slugs", "Subject Group UUIDs"):
        assert k in permissions
        permissions.pop(k)
    assert permissions == expected_permissions_result_with_default_config


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_include_subjects_from_subgroups_false(
        mocker, mock_gundi_client_v2, mock_erclient_class, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination,
        expected_permissions_result_with_include_subjects_from_subgroups_false
):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions",
        config_overrides={
            "include_subjects_from_subgroups_in_parent": False
        }
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class.return_value
    assert mock_erclient.get_me.called
    assert mock_erclient.get_event_types.called
    assert mock_erclient.get_subjectgroups.called
    assert "ui" in response
    ui_settings = response.get("ui", {})
    assert ui_settings.get("widget") == "DynamicJSONCard"
    permissions = response.get("data", {})
    for k in ("Event Type Slugs", "Event Category Slugs", "Subject Group UUIDs"):
        assert k in permissions
        permissions.pop(k)
    assert permissions == expected_permissions_result_with_include_subjects_from_subgroups_false


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_bad_token(
        mocker, mock_gundi_client_v2, mock_erclient_class_with_auth_401, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination,

):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class_with_auth_401)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions"
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class_with_auth_401.return_value
    assert mock_erclient.get_me.called
    response_data = response.get("data")
    user_details = response_data.get("User Details", {})
    assert user_details.get("error") == "EarthRanger rejected the credentials"


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_bad_password(
        mocker, mock_gundi_client_v2, mock_erclient_class_with_auth_400, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination,

):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class_with_auth_400)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions"
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class_with_auth_400.return_value
    assert mock_erclient.get_me.called
    response_data = response.get("data")
    user_details = response_data.get("User Details", {})
    # The token endpoint's 400 invalid_grant is a rejected login; the raw
    # error_description no longer reaches the card.
    assert user_details.get("error") == "EarthRanger rejected the credentials"


@pytest.mark.asyncio
async def test_execute_show_permissions_action_with_403_on_subjectgroups(
        mocker, mock_gundi_client_v2, mock_erclient_class_with_403_on_subjectgroups, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination, mock_er_403_on_subjectgroups_exception

):
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class_with_403_on_subjectgroups)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions"
    )

    assert mock_config_manager_er_destination.get_integration_details.called
    mock_erclient = mock_erclient_class_with_403_on_subjectgroups.return_value
    assert mock_erclient.get_me.called
    response_data = response.get("data")
    user_details = response_data.get("Subject Groups", {})
    exc = mock_er_403_on_subjectgroups_exception
    assert user_details.get("error") == "EarthRanger denied access with these credentials"


# ---------------------------------------------------------------------------
# Filtering: pull_events event_types / event_categories
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pull_events_event_type_and_category_filter_passed_to_er(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """Operator-supplied event_type / event_category slugs are resolved to ER UUIDs
    via get_event_types() and the UUIDs (not the slugs) are sent in the filter blob."""
    import json
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    # These slugs exist in the get_event_types_response conftest fixture:
    #   wildlife_sighting → id 0ae08721-6b7c-4d5e-aeda-cb3d1a38926f
    #   mapipedia_activity_rep → id cdcf6a31-5d64-4a5c-8bf9-bf7d146363d0
    #   category "monitoring" → id 6b359461-aa53-4116-bf2c-04cc580de4ef
    pull_events_data["event_types"] = ["wildlife_sighting", "mapipedia_activity_rep"]
    pull_events_data["event_categories"] = ["monitoring"]

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    er_filter = json.loads(mock_erclient_class.return_value.get_events.call_args.kwargs["filter"])
    # The filter carries the resolved UUIDs from the fixture, NOT the operator's
    # slugs — ER's events endpoint filters by event_type__id__in (UUIDs), so
    # passing raw slugs would have ER silently drop the filter and return
    # everything matching only the date window (the bug this test now guards).
    assert set(er_filter["event_type"]) == {
        "0ae08721-6b7c-4d5e-aeda-cb3d1a38926f",     # wildlife_sighting
        "cdcf6a31-5d64-4a5c-8bf9-bf7d146363d0",     # mapipedia_activity_rep
    }
    assert er_filter["event_category"] == ["6b359461-aa53-4116-bf2c-04cc580de4ef"]  # monitoring


def _patch_pull_runtime(mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
                        mock_get_gundi_api_key, mock_gundi_sensors_client_class,
                        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider):
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)


@pytest.mark.asyncio
async def test_pull_events_filter_resolves_a_v2_only_category_through_the_backfill(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """The dev regression of 2026-10-23: the v1 listing resolves "monitoring"
    but not "cmore_8334", whose types are all v2. pull_events must pass its
    filter to _fetch_event_type_maps so the categories endpoint fills the gap,
    and both category UUIDs reach ER's filter."""
    import json
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    pull_events_data["event_types"] = []
    pull_events_data["event_categories"] = ["monitoring", "cmore_8334"]
    mock_erclient_class.return_value.get_event_categories = mocker.AsyncMock(return_value=[
        {"value": "cmore_8334", "id": "cat-uuid-cmore", "display": "Cmore 8334", "is_active": True},
    ])
    _patch_pull_runtime(mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
                        mock_get_gundi_api_key, mock_gundi_sensors_client_class,
                        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider)

    await execute_action(integration_id=str(er_integration_v2_provider.id), action_id="pull_events")

    er_filter = json.loads(mock_erclient_class.return_value.get_events.call_args.kwargs["filter"])
    assert set(er_filter["event_category"]) == {"6b359461-aa53-4116-bf2c-04cc580de4ef", "cat-uuid-cmore"}


@pytest.mark.asyncio
async def test_pull_events_skips_without_advancing_when_the_category_backfill_fails(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """If the categories lookup fails while one filtered category resolved
    from v1, pulling with the partial filter would advance the watermark past
    events of the unresolved category and lose them. Skip instead, leaving
    the watermark where it was so the next run re-pulls the window."""
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    pull_events_data["event_types"] = []
    pull_events_data["event_categories"] = ["monitoring", "cmore_8334"]
    mock_erclient_class.return_value.get_event_categories = mocker.AsyncMock(side_effect=RuntimeError("503"))
    _patch_pull_runtime(mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
                        mock_get_gundi_api_key, mock_gundi_sensors_client_class,
                        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider)

    result = await execute_action(integration_id=str(er_integration_v2_provider.id), action_id="pull_events")

    assert not mock_erclient_class.return_value.get_events.called
    assert result["skipped_reason"] == "event_category_lookup_failed"
    watermark_writes = [
        c for c in mock_state_manager.set_state.await_args_list
        if "last_execution" in (c.kwargs.get("state") or {})
    ]
    assert watermark_writes == []


@pytest.mark.asyncio
async def test_pull_events_requests_notes_from_er(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """pull_events must pass include_notes to ER's events endpoint.

    ER's events-list endpoint omits the notes array unless include_notes is
    requested. Without it, er_event["notes"] is always empty, so a note added
    in ER never produces a {"notes": [...]} update_event and the downstream
    note → comment path silently never fires. Regression for GUNDI-5386.
    """
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    assert mock_erclient_class.return_value.get_events.called
    call_kwargs = mock_erclient_class.return_value.get_events.call_args.kwargs
    assert call_kwargs.get("include_notes") is True


@pytest.mark.parametrize(
    "filter_date_field, expected_er_key",
    [
        (None, "update_date"),                # default — no config override
        ("updated_at", "update_date"),
        ("event_time", "date_range"),
        ("created_at", "create_date"),
    ],
)
@pytest.mark.asyncio
async def test_pull_events_date_field_maps_to_er_filter_key(
        mocker, filter_date_field, expected_er_key,
        mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """The configured filter_date_field selects which ER filter key the date window goes into."""
    import json
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    if filter_date_field is not None:
        pull_events_data["filter_date_field"] = filter_date_field

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    er_filter = json.loads(mock_erclient_class.return_value.get_events.call_args.kwargs["filter"])
    other_keys = {"date_range", "create_date", "update_date"} - {expected_er_key}
    assert expected_er_key in er_filter
    assert "lower" in er_filter[expected_er_key]
    for k in other_keys:
        assert k not in er_filter


# ---------------------------------------------------------------------------
# Filtering: _resolve_source_ids unit tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resolve_source_ids_walks_subgroups(mocker):
    """A matched parent group includes every descendant subject's sources."""
    from app.actions.handlers import _resolve_source_ids

    parent_id = "parent-uuid"
    er_client = mocker.MagicMock()

    async def fake_get_subjectgroups(flat=False):
        return [{
            "id": parent_id,
            "name": "Parent",
            "subjects": [{"id": "subj-direct"}],
            "subgroups": [{
                "id": "child-uuid",
                "name": "Child",
                "subjects": [{"id": "subj-nested"}],
                "subgroups": [],
            }],
        }]

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        assert set(subject_ids) == {"subj-direct", "subj-nested"}
        return [
            {"subject": "subj-direct", "source": "src-1"},
            {"subject": "subj-nested", "source": "src-2"},
        ]

    er_client.get_subjectgroups.side_effect = fake_get_subjectgroups
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    sources = await _resolve_source_ids(er_client, group_ids=[parent_id])

    assert sources == {"src-1", "src-2"}


@pytest.mark.asyncio
async def test_resolve_source_ids_handles_paginated_subjectsources_response(mocker):
    """ER's subjectsources endpoint returns a paginated envelope
    ({count,next,previous,results}), not a flat list. _resolve_source_ids must
    read `results` rather than iterating the dict's (string) keys.

    Regression: pull_observations crashed with
    "AttributeError: 'str' object has no attribute 'get'".
    """
    from app.actions.handlers import _resolve_source_ids

    er_client = mocker.MagicMock()

    async def fake_get_subjectgroups(flat=False):
        return [{"id": "grp", "subjects": [{"id": "subj-1"}], "subgroups": []}]

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        return {
            "count": 2,
            "next": None,
            "previous": None,
            "results": [
                {"subject": "subj-1", "source": "src-1"},
                {"subject": "subj-1", "source": "src-2"},
            ],
        }

    er_client.get_subjectgroups.side_effect = fake_get_subjectgroups
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    sources = await _resolve_source_ids(er_client, group_ids=["grp"])

    assert sources == {"src-1", "src-2"}


@pytest.mark.asyncio
async def test_fetch_event_type_maps_handles_paginated_eventtypes_response(mocker):
    """ER's v2 eventtypes endpoint returns a paginated envelope, like
    subjectsources. _fetch_event_type_maps iterates the result, so it must
    normalize the envelope to its `results` list — otherwise it walks the
    dict's string keys and raises 'str' object has no attribute 'get'
    (the loop sits in an else-block, so the surrounding try/except wouldn't
    catch it)."""
    from erclient import VERSION_2_0
    from app.actions.handlers import _fetch_event_type_maps

    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=None, **kwargs):
        if version == VERSION_2_0:
            return {
                "count": 1,
                "next": None,
                "previous": None,
                "results": [
                    {"value": "wildlife_sighting", "display": "Wildlife Sighting", "id": "et-v2"},
                ],
            }
        return []  # v1: nothing

    async def fake_get_event_categories(include_inactive=False):
        return []

    er_client.get_event_types.side_effect = fake_get_event_types
    er_client.get_event_categories.side_effect = fake_get_event_categories

    maps = await _fetch_event_type_maps(er_client)

    assert maps.id_by_slug.get("wildlife_sighting") == "et-v2"
    assert maps.display_by_slug.get("wildlife_sighting") == "Wildlife Sighting"


@pytest.mark.asyncio
async def test_resolve_source_ids_dedups_across_overlapping_groups(mocker):
    """A subject in two configured groups only triggers one assignment lookup."""
    from app.actions.handlers import _resolve_source_ids

    er_client = mocker.MagicMock()

    async def fake_get_subjectgroups(flat=False):
        return [
            {
                "id": "group-a",
                "subjects": [{"id": "shared-subj"}, {"id": "subj-a"}],
                "subgroups": [],
            },
            {
                "id": "group-b",
                "subjects": [{"id": "shared-subj"}, {"id": "subj-b"}],
                "subgroups": [],
            },
        ]

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        # Dedup before lookup: shared-subj appears once.
        assert sorted(subject_ids) == ["shared-subj", "subj-a", "subj-b"]
        return [{"subject": s, "source": f"src-{s}"} for s in subject_ids]

    er_client.get_subjectgroups.side_effect = fake_get_subjectgroups
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    sources = await _resolve_source_ids(er_client, group_ids=["group-a", "group-b"])

    assert sources == {"src-shared-subj", "src-subj-a", "src-subj-b"}
    assert er_client.get_source_assignments.call_count == 1


@pytest.mark.asyncio
async def test_resolve_source_ids_empty_group_ids_short_circuits(mocker):
    """No configured groups → no ER calls at all."""
    from app.actions.handlers import _resolve_source_ids

    er_client = mocker.MagicMock()
    sources = await _resolve_source_ids(er_client, group_ids=[])

    assert sources == set()
    er_client.get_subjectgroups.assert_not_called()
    er_client.get_source_assignments.assert_not_called()


# ---------------------------------------------------------------------------
# Filtering: pull_observations end-to-end
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pull_observations_filters_by_resolved_source_ids(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """When subject_group_ids is set, only observations whose source is in the resolved set are forwarded."""
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["subject_group_ids"] = ["group-uuid"]
    # Pin the window to the config's start/end (the mocked last_execution is
    # later than the config end_datetime, which would yield an empty window).
    pull_obs_data["force_run_since_start"] = True

    # Override the er_client mocks to control resolution + observation batch
    async def fake_get_subjectgroups(flat=False):
        return [{
            "id": "group-uuid",
            "subjects": [{"id": "subj-1"}, {"id": "subj-2"}],
            "subgroups": [],
        }]

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        return [
            {"subject": "subj-1", "source": "src-keep-1"},
            {"subject": "subj-2", "source": "src-keep-2"},
        ]

    mocker.patch.object(
        mock_erclient_class.return_value, "get_subjectgroups", side_effect=fake_get_subjectgroups
    )
    mocker.patch.object(
        mock_erclient_class.return_value, "get_source_assignments", side_effect=fake_get_source_assignments
    )
    from app.actions.tests.conftest import AsyncIterator
    per_source = {
        "src-keep-1": [[{"id": "obs-1", "source": "src-keep-1", "recorded_at": "2025-01-01T00:00:00Z"}]],
        "src-keep-2": [[{"id": "obs-3", "source": "src-keep-2", "recorded_at": "2025-01-01T00:00:02Z"}]],
    }

    def fake_get_observations(**kwargs):
        return AsyncIterator(per_source.get(kwargs.get("source_id"), []))

    mock_erclient_class.return_value.get_observations.side_effect = fake_get_observations

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response == {
        "status": "complete",
        "observations_extracted": 2,
        "units_failed": 0,
        "filter_active": True,
        "sources_resolved": 2,
    }
    forwarded_sources = set()
    for call in mock_gundi_sensors_client_class.return_value.post_observations.call_args_list:
        for o in call.kwargs["data"]:
            forwarded_sources.add(o["source"])
    assert forwarded_sources == {"er-src-src-keep-1", "er-src-src-keep-2"}


@pytest.mark.asyncio
async def test_pull_observations_logs_error_and_skips_state_when_groups_resolve_to_zero(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """When configured groups resolve to zero sources, log ERROR, do NOT advance state, return zero."""
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["subject_group_ids"] = ["empty-group-uuid"]

    async def fake_get_subjectgroups(flat=False):
        # Group exists but has no subjects.
        return [{"id": "empty-group-uuid", "subjects": [], "subgroups": []}]

    mocker.patch.object(
        mock_erclient_class.return_value, "get_subjectgroups", side_effect=fake_get_subjectgroups
    )
    mock_log_activity = mocker.patch("app.actions.handlers.log_action_activity")
    mock_log_activity.return_value = async_return(None)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response == {
        "status": "skipped_no_sources",
        "observations_extracted": 0,
        "filter_active": True,
        "sources_resolved": 0,
    }
    mock_state_manager.set_state.assert_not_called()
    mock_log_activity.assert_called_once()
    log_kwargs = mock_log_activity.call_args.kwargs
    from gundi_core.events import LogLevel
    assert log_kwargs["level"] == LogLevel.ERROR
    assert "zero active sources" in log_kwargs["title"]


# ---------------------------------------------------------------------------
# show_permissions: raw slug/UUID fields
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_show_permissions_surfaces_raw_slugs_and_uuids(
        mocker, mock_gundi_client_v2, mock_erclient_class, er_integration_v2_provider,
        mock_publish_event, mock_config_manager_er_destination
):
    """show_permissions output exposes Event Type Slugs, Event Category Slugs, and Subject Group UUIDs."""
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_destination)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="show_permissions",
        config_overrides={"include_subjects_from_subgroups_in_parent": True},
    )

    data = response["data"]
    assert isinstance(data.get("Event Type Slugs"), list)
    assert isinstance(data.get("Event Category Slugs"), list)
    assert isinstance(data.get("Subject Group UUIDs"), list)
    # Slugs are sorted strings, not display names.
    assert data["Event Type Slugs"] == sorted(data["Event Type Slugs"])
    assert all(isinstance(uuid, str) for uuid in data["Subject Group UUIDs"])


# ---------------------------------------------------------------------------
# GUNDI-5386: pull_events new-vs-update branching
# ---------------------------------------------------------------------------

from app.actions.handlers import _emit_event_updates, _extract_object_id_from_post_events_response


def test_extract_object_id_from_post_events_response():
    """Pulls object_id out of the typical list-wrapped response, and degrades cleanly."""
    assert _extract_object_id_from_post_events_response(
        [{"object_id": "abc-123", "created_at": "..."}]
    ) == "abc-123"
    assert _extract_object_id_from_post_events_response(
        {"object_id": "single-dict-fallback"}
    ) == "single-dict-fallback"
    assert _extract_object_id_from_post_events_response([]) is None
    assert _extract_object_id_from_post_events_response(None) is None
    assert _extract_object_id_from_post_events_response("not-json") is None


@pytest.mark.asyncio
async def test_emit_event_updates_for_new_note(mocker):
    """A single new note in the ER event payload → one update_event_in_gundi call."""
    mock_update = mocker.patch("app.actions.handlers.update_event_in_gundi")
    mock_update.return_value = async_return({})
    state_record = {
        "gundi_object_id": "gundi-obj-1",
        "updated_at": "2026-06-01T00:00:00Z",
        "state": "active",
        "priority": 100,
        "title": "Snare check",
        "seen_note_ids": ["note-a"],
    }
    er_event = {
        "id": "er-uuid-1",
        "updated_at": "2026-06-02T00:00:00Z",
        "state": "active",
        "priority": 100,
        "title": "Snare check",
        "notes": [
            {"id": "note-a", "text": "old"},
            {"id": "note-b", "text": "fresh observation"},
        ],
    }
    emitted, new_seen = await _emit_event_updates(
        er_event=er_event, state_record=state_record, integration_id="int-1"
    )
    assert emitted == 1
    assert mock_update.call_count == 1
    call_kwargs = mock_update.call_args.kwargs
    assert call_kwargs["gundi_object_id"] == "gundi-obj-1"
    assert call_kwargs["changes"] == {"notes": [{"id": "note-b", "text": "fresh observation"}]}
    assert "note-a" in new_seen and "note-b" in new_seen


@pytest.mark.asyncio
async def test_emit_event_updates_for_field_changes(mocker):
    """Status, priority, and title changes each emit a separate update_event."""
    mock_update = mocker.patch("app.actions.handlers.update_event_in_gundi")
    mock_update.return_value = async_return({})
    state_record = {
        "gundi_object_id": "gundi-obj-2",
        "updated_at": "2026-06-01T00:00:00Z",
        "state": "new",
        "priority": 100,
        "title": "Old title",
        "seen_note_ids": [],
    }
    er_event = {
        "id": "er-uuid-2",
        "updated_at": "2026-06-02T00:00:00Z",
        "state": "active",       # changed
        "priority": 200,         # changed
        "title": "New title",    # changed
        "notes": [],
    }
    emitted, _ = await _emit_event_updates(
        er_event=er_event, state_record=state_record, integration_id="int-2"
    )
    assert emitted == 3
    # Each change goes into the PATCH body under the cdip-side field name (status, not state).
    sent_changes = [c.kwargs["changes"] for c in mock_update.call_args_list]
    assert {"status": "active"} in sent_changes
    assert {"priority": 200} in sent_changes
    assert {"title": "New title"} in sent_changes


@pytest.mark.asyncio
async def test_emit_event_updates_skips_when_nothing_changed(mocker):
    """No new notes and no field diffs → zero update_event_in_gundi calls."""
    mock_update = mocker.patch("app.actions.handlers.update_event_in_gundi")
    mock_update.return_value = async_return({})
    state_record = {
        "gundi_object_id": "gundi-obj-3",
        "updated_at": "2026-06-01T00:00:00Z",
        "state": "active",
        "priority": 100,
        "title": "Snare check",
        "seen_note_ids": ["note-x"],
    }
    er_event = {
        "id": "er-uuid-3",
        "updated_at": "2026-06-02T00:00:00Z",
        "state": "active",
        "priority": 100,
        "title": "Snare check",
        "notes": [{"id": "note-x", "text": "still here"}],
    }
    emitted, _ = await _emit_event_updates(
        er_event=er_event, state_record=state_record, integration_id="int-3"
    )
    assert emitted == 0
    mock_update.assert_not_called()


@pytest.mark.asyncio
async def test_pull_events_skips_event_when_updated_at_unchanged(
        mocker, mock_gundi_client_v2, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider,
        events_batch_one
):
    """If a previously-seen ER event reappears with the same updated_at, we no-op."""
    # State manager that returns a per-event record whose updated_at matches the first event.
    first_event = events_batch_one[0]
    mock_state_manager = mocker.MagicMock()

    async def fake_get_state(integration_id, action_id, source_id="no-source"):
        if source_id == first_event["id"]:
            return {
                "gundi_object_id": "gundi-obj-existing",
                "updated_at": first_event["updated_at"],
                "state": first_event.get("state"),
                "priority": first_event.get("priority"),
                "title": first_event.get("title"),
                "seen_note_ids": [],
            }
        return {"last_execution": "2023-11-17T11:20:00+0200"}

    mock_state_manager.get_state.side_effect = fake_get_state
    mock_state_manager.set_state.return_value = async_return(None)
    # Single-event batch keeps the test focused.
    from app.actions.tests.conftest import AsyncIterator
    mock_erclient_class.return_value.get_events.return_value = AsyncIterator([[first_event]])

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    mock_gundi_sensors_client_class.return_value.post_events.assert_not_called()
    assert response["events_skipped_unchanged"] == 1
    assert response["events_extracted"] == 0


# ---------------------------------------------------------------------------
# Title fallback: use EventType.display when an ER event has no title.
# ---------------------------------------------------------------------------

from app.actions.handlers import (
    EventTypeMaps,
    _fetch_event_type_maps,
    _resolve_slugs,
    transform_events_to_gundi_schema,
)


def test_transform_events_uses_event_title_when_present():
    """An explicit title on the ER event wins over the display map."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "poacher_sighting_rep", "title": "Snare check"}],
        event_type_display_by_slug={"poacher_sighting_rep": "Poacher Sighting Report"},
    )
    assert transformed[0]["title"] == "Snare check"


def test_transform_events_falls_back_to_display_when_title_missing():
    """No title on the event → use the EventType display name from the map."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "poacher_sighting_rep"}],
        event_type_display_by_slug={"poacher_sighting_rep": "Poacher Sighting Report"},
    )
    assert transformed[0]["title"] == "Poacher Sighting Report"


def test_transform_events_falls_through_to_slug_when_display_unmapped():
    """No title and the slug isn't in the display map → keep the prior slug fallback."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "some_unmapped_type"}],
        event_type_display_by_slug={"other": "Other Display"},
    )
    assert transformed[0]["title"] == "some_unmapped_type"


def test_transform_events_omits_title_when_event_type_also_missing():
    """No title, no event_type → no title set (the prior behavior)."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x"}],
        event_type_display_by_slug={"poacher_sighting_rep": "Poacher Sighting Report"},
    )
    assert "title" not in transformed[0]


def test_transform_events_no_display_map_arg_matches_prior_behavior():
    """Calling without the new kwarg preserves the original slug-only fallback."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "poacher_sighting_rep"}],
    )
    assert transformed[0]["title"] == "poacher_sighting_rep"


def test_transform_events_sets_source_to_event_type():
    """ER events have no per-device source, so the event_type is used as the
    Gundi source (external_source_id) instead of defaulting to 'default-source'."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "rhino_carcass"}],
    )
    assert transformed[0]["source"] == "rhino_carcass"


def test_transform_events_omits_source_when_event_type_missing():
    """No event_type → no source set (let downstream default it)."""
    transformed = transform_events_to_gundi_schema(events=[{"id": "x"}])
    assert "source" not in transformed[0]


@pytest.mark.asyncio
async def test_fetch_event_type_maps_merges_v1_and_v2(mocker):
    """ER's v1 and v2 event-type endpoints each return only their own version's
    types. The helper queries both and merges, with v1 contributing category
    UUIDs (nested object) and v2 contributing slug→id mappings for v2-only types."""
    from erclient import VERSION_1_0, VERSION_2_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return [
                {
                    "value": "wildlife_sighting_rep",
                    "display": "Wildlife Sighting Report",
                    "id": "v1-type-uuid",
                    "category": {"value": "wildlife", "id": "cat-uuid-w", "is_active": True},
                },
            ]
        if version == VERSION_2_0:
            return [
                # v2 carries category as a bare slug, not a nested dict.
                {
                    "value": "coyote_carcass",
                    "display": "Coyote Carcass",
                    "id": "v2-type-uuid",
                    "category": "wildlife",
                },
            ]
        return []

    er_client.get_event_types = fake_get_event_types
    er_client.get_event_categories = mocker.AsyncMock(return_value=[])
    maps = await _fetch_event_type_maps(er_client)
    # Both versions contribute to display + id maps.
    assert maps.display_by_slug == {
        "wildlife_sighting_rep": "Wildlife Sighting Report",
        "coyote_carcass": "Coyote Carcass",
    }
    assert maps.id_by_slug == {
        "wildlife_sighting_rep": "v1-type-uuid",
        "coyote_carcass": "v2-type-uuid",
    }
    # v1's nested category dict populates category_id_by_slug. No category
    # filter was asked for, so the categories endpoint is not called.
    assert maps.category_id_by_slug == {"wildlife": "cat-uuid-w"}
    er_client.get_event_categories.assert_not_awaited()


@pytest.mark.asyncio
async def test_fetch_event_type_maps_falls_back_to_categories_endpoint(mocker):
    """If only v2 event types exist (no nested category UUIDs), the helper hits
    the /event_categories endpoint to populate category_id_by_slug."""
    from erclient import VERSION_1_0, VERSION_2_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return []  # ER instance has no v1 types
        return [
            {
                "value": "coyote_carcass",
                "display": "Coyote Carcass",
                "id": "v2-type-uuid",
                "category": "wildlife",
            },
        ]

    async def fake_get_event_categories(**kwargs):
        return [
            {"value": "wildlife", "id": "cat-uuid-w", "display": "Wildlife", "is_active": True},
            {"value": "monitoring", "id": "cat-uuid-m", "display": "Monitoring", "is_active": True},
        ]

    er_client.get_event_types = fake_get_event_types
    er_client.get_event_categories = fake_get_event_categories

    maps = await _fetch_event_type_maps(er_client, wanted_categories=["wildlife"])
    assert maps.id_by_slug == {"coyote_carcass": "v2-type-uuid"}
    # "wildlife" was wanted and missing after v1+v2 → categories endpoint backfilled.
    assert maps.category_id_by_slug == {
        "wildlife": "cat-uuid-w",
        "monitoring": "cat-uuid-m",
    }


@pytest.mark.asyncio
async def test_fetch_event_type_maps_fills_v2_only_categories_from_the_categories_endpoint(mocker):
    """A site with older v1 types AND a category holding only v2 types (e.g.
    the CMORE connector's generated cmore_<group> category): v1 contributes
    its own categories, so the map is not empty, but the v2-only category is
    missing from it. The categories endpoint must still fill the gap, or a
    pull filtered on that category resolves nothing (seen on dev, 2026-10-23)."""
    from erclient import VERSION_1_0, VERSION_2_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return [{
                "value": "wildlife_sighting_rep", "display": "Wildlife Sighting Report", "id": "v1-type-uuid",
                "category": {"value": "wildlife", "id": "cat-uuid-w", "is_active": True},
            }]
        return [{
            "value": "cmore_8334_20_evidence_of_poacher", "display": "Evidence of Poacher",
            "id": "v2-type-uuid", "category": "cmore_8334",
        }]

    async def fake_get_event_categories(**kwargs):
        return [
            {"value": "wildlife", "id": "cat-uuid-w-from-endpoint", "display": "Wildlife", "is_active": True},
            {"value": "cmore_8334", "id": "cat-uuid-cmore", "display": "Cmore 8334", "is_active": True},
        ]

    er_client.get_event_types = fake_get_event_types
    er_client.get_event_categories = fake_get_event_categories

    maps = await _fetch_event_type_maps(er_client, wanted_categories=["cmore_8334"])
    assert maps.category_id_by_slug == {
        "wildlife": "cat-uuid-w",  # v1's own answer is kept
        "cmore_8334": "cat-uuid-cmore",  # the v2-only category is filled in
    }
    assert maps.category_display_by_slug["cmore_8334"] == "Cmore 8334"


@pytest.mark.asyncio
async def test_fetch_event_type_maps_skips_the_categories_call_when_every_wanted_slug_resolved(mocker):
    """No extra request (and no warning on a site that refuses the endpoint)
    when v1 already resolved every category the pull filters on."""
    from erclient import VERSION_1_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return [{"value": "a", "display": "A", "id": "t1",
                     "category": {"value": "wildlife", "id": "cat-w", "display": "Wildlife"}}]
        return []

    er_client.get_event_types = fake_get_event_types
    er_client.get_event_categories = mocker.AsyncMock(side_effect=AssertionError("must not be called"))
    maps = await _fetch_event_type_maps(er_client, wanted_categories=["wildlife"])
    assert maps.category_id_by_slug == {"wildlife": "cat-w"}


@pytest.mark.asyncio
async def test_fetch_event_type_maps_backfill_includes_inactive_and_prefers_endpoint_display(mocker):
    """Inactive categories resolve like v1-backed ones do, and the categories
    endpoint's display name wins over a v1 copy (it is the canonical one)."""
    from erclient import VERSION_1_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return [{"value": "a", "display": "A", "id": "t1",
                     "category": {"value": "wildlife", "id": "cat-w", "display": "Old label"}}]
        return []

    er_client.get_event_types = fake_get_event_types
    er_client.get_event_categories = mocker.AsyncMock(return_value=[
        {"value": "wildlife", "id": "cat-w", "display": "Wildlife", "is_active": True},
        {"value": "retired", "id": "cat-r", "display": "Retired", "is_active": False},
    ])
    maps = await _fetch_event_type_maps(er_client, all_categories=True)
    er_client.get_event_categories.assert_awaited_once_with(include_inactive=True)
    assert maps.category_id_by_slug["retired"] == "cat-r"
    assert maps.category_display_by_slug["wildlife"] == "Wildlife"


@pytest.mark.asyncio
async def test_fetch_event_type_maps_v1_succeeds_v2_fails(mocker):
    """One endpoint failing doesn't break the other."""
    from erclient import VERSION_1_0, VERSION_2_0
    er_client = mocker.MagicMock()

    async def fake_get_event_types(version=VERSION_1_0, **kwargs):
        if version == VERSION_1_0:
            return [
                {
                    "value": "wildlife_sighting_rep",
                    "display": "Wildlife Sighting Report",
                    "id": "v1-type-uuid",
                    "category": {"value": "wildlife", "id": "cat-uuid-w"},
                },
            ]
        raise ERClientPermissionDenied(
            "ER Forbidden ON GET https://gundi-er.pamdas.org/api/v2.0/activity/eventtypes.",
            status_code=403,
            response_body="{}",
        )

    er_client.get_event_types = fake_get_event_types
    maps = await _fetch_event_type_maps(er_client)
    assert maps.id_by_slug == {"wildlife_sighting_rep": "v1-type-uuid"}
    assert maps.category_id_by_slug == {"wildlife": "cat-uuid-w"}


@pytest.mark.asyncio
async def test_fetch_event_type_maps_degrades_to_empty_when_everything_fails(mocker):
    """v1, v2, and categories all 403 → all maps empty (callers will skip pull)."""
    er_client = mocker.MagicMock()

    async def boom_event_types(**kwargs):
        raise ERClientPermissionDenied(
            "ER Forbidden", status_code=403, response_body="{}"
        )

    async def boom_categories(**kwargs):
        raise ERClientPermissionDenied(
            "ER Forbidden", status_code=403, response_body="{}"
        )

    er_client.get_event_types = boom_event_types
    er_client.get_event_categories = boom_categories

    maps = await _fetch_event_type_maps(er_client)
    assert isinstance(maps, EventTypeMaps)
    assert maps.display_by_slug == {}
    assert maps.id_by_slug == {}
    assert maps.category_id_by_slug == {}


def test_resolve_slugs_splits_known_from_unknown():
    """Known slugs map to their IDs; unknowns surface separately for the WARN log."""
    resolved, unresolved = _resolve_slugs(
        ["a", "typo", "b"], {"a": "id-a", "b": "id-b", "c": "id-c"}
    )
    assert resolved == ["id-a", "id-b"]
    assert unresolved == ["typo"]


def test_resolve_slugs_with_empty_inputs():
    """Both axes use this helper; empty config + empty map should noop cleanly."""
    assert _resolve_slugs([], {"a": "id"}) == ([], [])
    assert _resolve_slugs(["a"], {}) == ([], ["a"])


@pytest.mark.asyncio
async def test_pull_events_falls_back_to_slug_when_event_types_unavailable(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_get_gundi_api_key,
        mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider,
        mock_erclient_class,
):
    """End-to-end: get_event_types raises → titleless events still flow through to
    Gundi with the event_type slug as their title."""
    # The ER client raises on get_event_types but returns one titleless event
    # from get_events. The handler should swallow the first error, treat the
    # display map as empty, and fall back to the slug for the title.
    async def boom():
        raise ERClientPermissionDenied(
            "ER Forbidden ON GET https://gundi-er.pamdas.org/api/v1.0/activity/events/eventtypes.",
            status_code=403,
            response_body="{}",
        )

    mock_erclient_class.return_value.get_event_types = boom

    from app.actions.tests.conftest import AsyncIterator
    titleless_event = {
        "id": "untitled-event-uuid",
        "event_type": "poacher_sighting_rep",
        # Note: no 'title' key set.
        "updated_at": "2026-06-09T00:00:00Z",
        "created_at": "2026-06-09T00:00:00Z",
    }
    mock_erclient_class.return_value.get_events.return_value = AsyncIterator([[titleless_event]])

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    # The event was forwarded once with the slug as the title.
    post_events_calls = mock_gundi_sensors_client_class.return_value.post_events.call_args_list
    assert len(post_events_calls) == 1
    posted = post_events_calls[0].kwargs["data"]
    assert posted[0]["title"] == "poacher_sighting_rep"


@pytest.mark.asyncio
async def test_pull_events_skips_when_all_event_type_slugs_unresolvable(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider,
):
    """If every configured event_type slug fails to resolve, skip the pull and
    log ERROR — rather than silently fetching everything because ER drops
    invalid filter blobs."""
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    pull_events_data["event_types"] = ["typo_one", "typo_two"]
    pull_events_data["event_categories"] = []

    mock_log = mocker.patch("app.actions.handlers.log_action_activity")
    mock_log.return_value = async_return(None)

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    mock_erclient_class.return_value.get_events.assert_not_called()
    mock_state_manager.set_state.assert_not_called()  # watermark NOT advanced
    assert response["skipped_reason"] == "no_resolvable_event_types"
    # An ERROR-level activity log named the typoed slugs so ops can fix it.
    error_log = next(
        c for c in mock_log.call_args_list
        if c.kwargs.get("level") == LogLevel.ERROR
    )
    assert error_log.kwargs["data"]["configured_event_types"] == ["typo_one", "typo_two"]


@pytest.mark.asyncio
async def test_pull_events_warns_about_partially_unresolvable_slugs(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider,
):
    """A mix of known-good and typoed slugs logs a WARNING and proceeds with
    the known-good ones (better than failing the whole pull)."""
    pull_events_data = er_integration_v2_provider.get_action_config("pull_events").data
    pull_events_data["event_types"] = ["wildlife_sighting", "typo_slug"]
    pull_events_data["event_categories"] = []

    mock_log = mocker.patch("app.actions.handlers.log_action_activity")
    mock_log.return_value = async_return(None)

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_events",
    )

    # We DID call get_events — with the one resolvable slug's UUID in the filter.
    er_filter = json.loads(mock_erclient_class.return_value.get_events.call_args.kwargs["filter"])
    assert er_filter["event_type"] == ["0ae08721-6b7c-4d5e-aeda-cb3d1a38926f"]
    # And we surfaced the typoed slug via a WARNING activity log.
    warning_log = next(
        c for c in mock_log.call_args_list
        if c.kwargs.get("level") == LogLevel.WARNING
    )
    assert warning_log.kwargs["data"]["unresolved_event_types"] == ["typo_slug"]


# ---------------------------------------------------------------------------
# Cross-reference deep-link: provider_metadata.source_event_url in transformed
# events so downstream destinations (CMORE) can render a click-through.
# ---------------------------------------------------------------------------

from urllib.parse import urlparse as _urlparse
from app.actions.handlers import _er_ui_root


def test_er_ui_root_strips_path_query_and_fragment():
    """Normalize the integration's base_url to scheme://netloc so we don't
    accidentally embed '/api/v1.0' or query params into deep-link URLs."""
    assert _er_ui_root(_urlparse("https://gundi-er.pamdas.org")) == "https://gundi-er.pamdas.org"
    assert _er_ui_root(_urlparse("https://gundi-er.pamdas.org/api/v1.0")) == "https://gundi-er.pamdas.org"
    assert _er_ui_root(_urlparse("https://gundi-er.pamdas.org:8443/foo?x=1")) == "https://gundi-er.pamdas.org:8443"
    # Unparseable / blank → empty string (caller treats as "skip the deep-link").
    assert _er_ui_root(_urlparse("")) == ""
    assert _er_ui_root(_urlparse("not-a-url")) == ""


def test_transform_events_emits_source_event_url_in_provider_metadata():
    """The deep-link is built as ``{er_ui_root}/events/{er_event_id}`` and lands
    in provider_metadata.source_event_url, separate from event_details and
    additional. CMORE-side handler reads this to render a click-through."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "907a54b9-808b-45a6-919c-b6dd204c32c6", "event_type": "wildlife_sighting"}],
        er_ui_root="https://gundi-dev.staging.pamdas.org",
    )
    assert transformed[0]["provider_metadata"] == {
        "source_event_url": "https://gundi-dev.staging.pamdas.org/events/907a54b9-808b-45a6-919c-b6dd204c32c6",
    }


def test_transform_events_omits_provider_metadata_when_ui_root_missing():
    """No er_ui_root → no provider_metadata block at all (backward compatible)."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "abc", "event_type": "wildlife_sighting"}],
    )
    assert "provider_metadata" not in transformed[0]


def test_transform_events_omits_provider_metadata_when_event_id_missing():
    """No event id → no provider_metadata (don't emit a URL pointing at ``/events/None``)."""
    transformed = transform_events_to_gundi_schema(
        events=[{"event_type": "wildlife_sighting"}],
        er_ui_root="https://gundi-dev.staging.pamdas.org",
    )
    assert "provider_metadata" not in transformed[0]


def test_transform_events_uses_event_time_for_recorded_at():
    """recorded_at is the event's own ``time``, not ``created_at`` (the save
    time) — CMORE shows it as the event's dateOccurred."""
    transformed = transform_events_to_gundi_schema(
        events=[{
            "id": "x", "event_type": "wildlife_sighting",
            "time": "2026-06-10T13:03:25-07:00",
            "created_at": "2026-06-10T13:04:02-07:00",
        }],
    )
    assert transformed[0]["recorded_at"] == "2026-06-10T13:03:25-07:00"


def test_transform_events_recorded_at_falls_back_to_created_at():
    """No ``time`` → fall back to ``created_at`` (prior behavior)."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "wildlife_sighting", "created_at": "2026-06-10T13:04:02-07:00"}],
    )
    assert transformed[0]["recorded_at"] == "2026-06-10T13:04:02-07:00"


def test_transform_events_includes_serial_number_in_provider_metadata():
    """The ER serial_number rides in provider_metadata (Event has no `additional`),
    alongside the deep-link, for CMORE to render in the title and comment."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "907a54b9", "event_type": "rhino_carcass", "serial_number": 267}],
        er_ui_root="https://gundi-dev.staging.pamdas.org",
    )
    pm = transformed[0]["provider_metadata"]
    assert pm["serial_number"] == 267
    assert pm["source_event_url"] == "https://gundi-dev.staging.pamdas.org/events/907a54b9"


def test_transform_events_serial_number_without_ui_root():
    """serial_number is included even when there's no er_ui_root (no deep-link)."""
    transformed = transform_events_to_gundi_schema(
        events=[{"id": "x", "event_type": "rhino_carcass", "serial_number": 5}],
    )
    assert transformed[0]["provider_metadata"] == {"serial_number": 5}


def test_transform_events_reported_by_user_uses_full_name():
    """An ER user reporter rides in provider_metadata.reported_by as a display
    name, so CMORE can show who reported the event instead of the integration
    account."""
    transformed = transform_events_to_gundi_schema(
        events=[{
            "id": "x", "event_type": "rhino_carcass",
            "reported_by": {"content_type": "accounts.user", "id": "u1",
                            "username": "jdoe", "first_name": "Jane", "last_name": "Doe"},
        }],
    )
    assert transformed[0]["provider_metadata"]["reported_by"] == "Jane Doe"


def test_transform_events_reported_by_user_falls_back_to_username():
    transformed = transform_events_to_gundi_schema(
        events=[{
            "id": "x", "event_type": "rhino_carcass",
            "reported_by": {"content_type": "accounts.user", "id": "u1",
                            "username": "jdoe", "first_name": "", "last_name": None},
        }],
    )
    assert transformed[0]["provider_metadata"]["reported_by"] == "jdoe"


def test_transform_events_reported_by_subject_uses_subject_name():
    transformed = transform_events_to_gundi_schema(
        events=[{
            "id": "x", "event_type": "rhino_carcass",
            "reported_by": {"content_type": "observations.subject", "id": "s1",
                            "name": "Ranger Unit 4", "subject_type": "person"},
        }],
    )
    assert transformed[0]["provider_metadata"]["reported_by"] == "Ranger Unit 4"


def test_transform_events_without_reporter_omits_reported_by():
    """No reporter (None) or an unrecognised shape adds nothing, so an older
    event or a bare id never produces a provider_metadata key."""
    for reported_by in (None, "a-bare-id", {"content_type": "accounts.user", "id": "u1"}):
        transformed = transform_events_to_gundi_schema(
            events=[{"id": "x", "event_type": "rhino_carcass", "serial_number": 5,
                     "reported_by": reported_by}],
        )
        assert transformed[0]["provider_metadata"] == {"serial_number": 5}


def test_chunked_splits_into_fixed_size_groups():
    from app.actions.handlers import _chunked
    assert list(_chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]


def test_chunked_empty_yields_nothing():
    from app.actions.handlers import _chunked
    assert list(_chunked([], 3)) == []


def test_iter_subwindows_splits_window_by_days():
    from app.actions.handlers import _iter_subwindows
    windows = _iter_subwindows("2025-01-01T00:00:00+00:00", "2025-01-03T00:00:00+00:00", 1)
    assert windows == [
        ("2025-01-01T00:00:00+00:00", "2025-01-02T00:00:00+00:00"),
        ("2025-01-02T00:00:00+00:00", "2025-01-03T00:00:00+00:00"),
    ]


def test_iter_subwindows_last_window_clipped_to_end():
    from app.actions.handlers import _iter_subwindows
    windows = _iter_subwindows("2025-01-01T00:00:00+00:00", "2025-01-02T12:00:00+00:00", 1)
    assert windows[-1] == ("2025-01-02T00:00:00+00:00", "2025-01-02T12:00:00+00:00")


def test_iter_subwindows_handles_er_offset_without_colon():
    from app.actions.handlers import _iter_subwindows
    # ER emits offsets like +0200 (no colon); must not raise.
    windows = _iter_subwindows("2023-11-17T11:20:00+0200", "2023-11-18T11:20:00+0200", 1)
    assert len(windows) == 1


def test_iter_subwindows_empty_when_start_not_before_end():
    from app.actions.handlers import _iter_subwindows
    assert _iter_subwindows("2025-01-02T00:00:00+00:00", "2025-01-01T00:00:00+00:00", 1) == []


def test_iter_subwindows_floors_subwindow_days_to_one():
    from app.actions.handlers import _iter_subwindows
    windows = _iter_subwindows("2025-01-01T00:00:00+00:00", "2025-01-02T00:00:00+00:00", 0)
    assert len(windows) == 1


def test_iter_subwindows_treats_naive_start_as_utc():
    # A naive start (no offset, e.g. from user config) must not raise when the
    # end is timezone-aware; the naive value is interpreted as UTC.
    from app.actions.handlers import _iter_subwindows
    windows = _iter_subwindows("2025-01-01T00:00:00", "2025-01-02T00:00:00+00:00", 1)
    assert windows == [("2025-01-01T00:00:00+00:00", "2025-01-02T00:00:00+00:00")]


def test_iter_subwindows_multiday_stride():
    from app.actions.handlers import _iter_subwindows
    windows = _iter_subwindows("2025-01-01T00:00:00+00:00", "2025-01-15T00:00:00+00:00", 7)
    assert windows == [
        ("2025-01-01T00:00:00+00:00", "2025-01-08T00:00:00+00:00"),
        ("2025-01-08T00:00:00+00:00", "2025-01-15T00:00:00+00:00"),
    ]


def test_pull_observations_config_backfill_defaults():
    from app.actions.configurations import PullObservationsConfig
    cfg = PullObservationsConfig(start_datetime="2025-01-01T00:00:00+00:00")
    assert cfg.subwindow_days == 1
    assert cfg.continue_immediately is False


# ---------------------------------------------------------------------------
# _fetch_source_assignments: chunked subjectsources fetch with diagnostics
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fetch_source_assignments_chunks_subject_ids(mocker):
    """Subjects are chunked into SUBJECT_ID_CHUNK_SIZE-sized requests and aggregated."""
    from app.actions.handlers import _fetch_source_assignments

    calls = []

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        calls.append(list(subject_ids))
        return [{"subject": s, "source": f"src-{s}"} for s in subject_ids]

    er_client = mocker.MagicMock()
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    subject_ids = [f"subj-{i}" for i in range(60)]  # > 2 chunks of 25
    assignments = await _fetch_source_assignments(er_client, subject_ids)

    assert [len(c) for c in calls] == [25, 25, 10]
    assert len(assignments) == 60


@pytest.mark.asyncio
async def test_fetch_source_assignments_warns_on_paginated_next(mocker, caplog):
    """A chunk whose envelope carries a 'next' is flagged loudly (data may be dropped)."""
    import logging
    from app.actions.handlers import _fetch_source_assignments

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        return {"count": 200, "next": "http://er/subjectsources?cursor=abc",
                "previous": None, "results": [{"subject": "s", "source": "src-1"}]}

    er_client = mocker.MagicMock()
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    with caplog.at_level(logging.WARNING):
        assignments = await _fetch_source_assignments(er_client, ["s"])

    assert assignments == [{"subject": "s", "source": "src-1"}]
    assert any("paginated" in r.message.lower() or "next" in r.message.lower()
               for r in caplog.records)


@pytest.mark.asyncio
async def test_fetch_source_assignments_skips_malformed_records(mocker, caplog):
    """Records that aren't dicts-with-source are skipped, not crashed on."""
    import logging
    from app.actions.handlers import _fetch_source_assignments

    async def fake_get_source_assignments(subject_ids=None, source_ids=None):
        return ["a-bare-string", {"subject": "s"}, {"subject": "s", "source": "src-ok"}]

    er_client = mocker.MagicMock()
    er_client.get_source_assignments.side_effect = fake_get_source_assignments

    with caplog.at_level(logging.WARNING):
        assignments = await _fetch_source_assignments(er_client, ["s"])

    assert assignments == [{"subject": "s", "source": "src-ok"}]
    assert any("malformed" in r.message.lower() for r in caplog.records)


@pytest.mark.asyncio
async def test_acquire_backfill_lease_returns_false_when_held(mocker):
    from app.actions.handlers import _acquire_backfill_lease, BACKFILL_LOCK_SOURCE_ID, LOCK_MARGIN_SECONDS
    from app import settings
    sm = mocker.patch("app.actions.handlers.state_manager")
    sm.set_if_absent.return_value = async_return_local(False)
    got = await _acquire_backfill_lease("int-1")
    assert got is False
    kwargs = sm.set_if_absent.call_args.kwargs
    assert kwargs["source_id"] == BACKFILL_LOCK_SOURCE_ID
    assert kwargs["action_id"] == "pull_observations"
    assert kwargs["ttl_seconds"] == int(settings.MAX_ACTION_EXECUTION_TIME) + LOCK_MARGIN_SECONDS


@pytest.mark.asyncio
async def test_acquire_backfill_lease_fails_open_on_redis_error(mocker):
    from app.actions.handlers import _acquire_backfill_lease
    sm = mocker.patch("app.actions.handlers.state_manager")
    sm.set_if_absent.side_effect = RuntimeError("redis down")
    # Fail open: a missing lease is a rare duplicate, not a crash.
    assert await _acquire_backfill_lease("int-1") is True


@pytest.mark.asyncio
async def test_release_backfill_lease_deletes_lock_key(mocker):
    from app.actions.handlers import _release_backfill_lease, BACKFILL_LOCK_SOURCE_ID
    sm = mocker.patch("app.actions.handlers.state_manager")
    sm.delete_state.return_value = async_return_local(None)
    await _release_backfill_lease("int-1")
    kwargs = sm.delete_state.call_args.kwargs
    assert kwargs["source_id"] == BACKFILL_LOCK_SOURCE_ID
    assert kwargs["action_id"] == "pull_observations"


def test_build_backfill_cursor_with_sources():
    from app.actions.handlers import _build_backfill_cursor
    cursor = _build_backfill_cursor(
        start="2025-01-01T00:00:00+00:00",
        end="2025-01-03T00:00:00+00:00",
        subwindow_days=1,
        source_ids={"src-b", "src-a"},
    )
    assert cursor == {
        "start": "2025-01-01T00:00:00+00:00",
        "end": "2025-01-03T00:00:00+00:00",
        "subwindow_days": 1,
        "sources": ["src-a", "src-b"],  # sorted, deterministic
        "window_index": 0,
        "source_index": 0,
        "no_progress_count": 0,
    }


def test_build_backfill_cursor_without_sources_uses_none_sentinel():
    from app.actions.handlers import _build_backfill_cursor
    cursor = _build_backfill_cursor(
        start="2025-01-01T00:00:00+00:00",
        end="2025-01-02T00:00:00+00:00",
        subwindow_days=1,
        source_ids=set(),
    )
    # No group filter → one synthetic source (None) = whole-instance per window.
    assert cursor["sources"] == [None]


@pytest.mark.asyncio
async def test_save_backfill_cursor_preserves_last_execution(mocker):
    from app.actions.handlers import _save_backfill_cursor
    sm = mocker.patch("app.actions.handlers.state_manager")
    sm.set_state.return_value = async_return_local(None)
    cursor = {"window_index": 1, "source_index": 0}
    await _save_backfill_cursor("int-1", last_execution="2023-01-01T00:00:00+00:00", cursor=cursor)
    saved = sm.set_state.call_args.kwargs["state"]
    assert saved == {"last_execution": "2023-01-01T00:00:00+00:00", "backfill": cursor}


@pytest.mark.asyncio
async def test_save_backfill_cursor_omits_absent_last_execution(mocker):
    from app.actions.handlers import _save_backfill_cursor
    sm = mocker.patch("app.actions.handlers.state_manager")
    sm.set_state.return_value = async_return_local(None)
    cursor = {"window_index": 0, "source_index": 0}
    await _save_backfill_cursor("int-1", last_execution=None, cursor=cursor)
    saved = sm.set_state.call_args.kwargs["state"]
    assert saved == {"backfill": cursor}
    assert "last_execution" not in saved


@pytest.mark.asyncio
async def test_pull_source_window_passes_source_and_window_to_er(mocker):
    from app.actions.handlers import _pull_source_window, BATCH_SIZE
    from app.actions.tests.conftest import AsyncIterator

    er_client = mocker.MagicMock()
    er_client.get_observations.return_value = AsyncIterator([[
        {"id": "o1", "source": "src-1", "recorded_at": "2025-01-01T00:00:00Z"},
    ]])
    sent = mocker.patch("app.actions.handlers.send_observations_to_gundi")
    sent.return_value = async_return_local(None)

    count = await _pull_source_window(
        er_client, "src-1", "2025-01-01T00:00:00+00:00",
        "2025-01-02T00:00:00+00:00", integration_id="int-1",
    )

    assert count == 1
    kwargs = er_client.get_observations.call_args.kwargs
    assert kwargs["source_id"] == "src-1"
    assert kwargs["start"] == "2025-01-01T00:00:00+00:00"
    assert kwargs["end"] == "2025-01-02T00:00:00+00:00"
    assert kwargs["batch_size"] == BATCH_SIZE


@pytest.mark.asyncio
async def test_pull_source_window_none_source_sends_no_source_id(mocker):
    from app.actions.handlers import _pull_source_window
    from app.actions.tests.conftest import AsyncIterator

    er_client = mocker.MagicMock()
    er_client.get_observations.return_value = AsyncIterator([[
        {"id": "o1", "source": "src-x", "recorded_at": "2025-01-01T00:00:00Z"},
    ]])
    sent = mocker.patch("app.actions.handlers.send_observations_to_gundi")
    sent.return_value = async_return_local(None)

    await _pull_source_window(
        er_client, None, "2025-01-01T00:00:00+00:00",
        "2025-01-02T00:00:00+00:00", integration_id="int-1",
    )

    assert "source_id" not in er_client.get_observations.call_args.kwargs


@pytest.mark.asyncio
async def test_pull_observations_resumes_from_existing_cursor(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """A live cursor is authoritative: the run resumes from it and does NOT
    re-resolve sources."""
    cursor = {
        "start": "2025-01-01T00:00:00+00:00",
        "end": "2025-01-02T00:00:00+00:00",
        "subwindow_days": 1,
        "sources": ["src-a"],
        "window_index": 0,
        "source_index": 0,
        "no_progress_count": 0,
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00",
        "backfill": cursor,
    })

    from app.actions.tests.conftest import AsyncIterator
    mock_erclient_class.return_value.get_observations.side_effect = (
        lambda **kw: AsyncIterator([[{"id": "o1", "source": "src-a", "recorded_at": "2025-01-01T01:00:00Z"}]])
    )

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "complete"
    # Resumed run never resolves sources from groups.
    mock_erclient_class.return_value.get_subjectgroups.assert_not_called()
    # Final set_state advances the watermark to the window end.
    final = mock_state_manager.set_state.call_args.kwargs["state"]
    assert final == {"last_execution": "2025-01-02T00:00:00+00:00"}


@pytest.mark.asyncio
async def test_pull_observations_yields_in_progress_when_budget_exceeded(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """When the soft budget is already spent at the first unit, the run commits a
    cursor and returns in_progress without fetching observations."""
    cursor = {
        "start": "2025-01-01T00:00:00+00:00",
        "end": "2025-01-05T00:00:00+00:00",
        "subwindow_days": 1,
        "sources": ["src-a"],
        "window_index": 0,
        "source_index": 0,
        "no_progress_count": 0,
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00",
        "backfill": cursor,
    })
    # Force "budget exceeded" at the first unit. Each call advances the clock by
    # a full budget's worth, so whichever call the handler treats as
    # start_monotonic, the very next budget check already exceeds the budget.
    # A function (not a fixed-length list) avoids StopIteration if unrelated
    # library code also calls time.monotonic during the run.
    _mono = {"n": 0}

    def fake_monotonic():
        _mono["n"] += 1
        return _mono["n"] * 10 ** 9

    mocker.patch("app.actions.handlers.time.monotonic", side_effect=fake_monotonic)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "in_progress"
    assert response["window_index"] == 0 and response["source_index"] == 0
    mock_erclient_class.return_value.get_observations.assert_not_called()
    # Cursor was persisted (set_state called with a "backfill" key).
    saved = mock_state_manager.set_state.call_args.kwargs["state"]
    assert "backfill" in saved


@pytest.mark.asyncio
async def test_pull_observations_skips_when_lease_held(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """An overlapping invocation (lease already held) is a clean no-op: no cursor
    read, no ER calls."""
    mock_state_manager.set_if_absent.return_value = async_return_local(False)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response == {"skipped": True, "reason": "backfill_in_progress"}
    mock_erclient_class.return_value.get_observations.assert_not_called()
    mock_state_manager.get_state.assert_not_called()


@pytest.mark.asyncio
async def test_pull_observations_self_retriggers_when_enabled(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """With continue_immediately on, an in_progress run re-triggers the next chunk."""
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["continue_immediately"] = True

    cursor = {
        "start": "2025-01-01T00:00:00+00:00", "end": "2025-01-05T00:00:00+00:00",
        "subwindow_days": 1, "sources": ["src-a"],
        "window_index": 0, "source_index": 0, "no_progress_count": 0,
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00", "backfill": cursor,
    })
    # time.monotonic is shared with action_runner, so the absolute call count
    # before the handler's start_monotonic is irrelevant: advance 300s per call.
    # start -> first budget check is +300s (< 432 budget, one unit runs), the
    # next check is +600s (> budget) so the run yields in_progress.
    mocker.patch(
        "app.actions.handlers.time.monotonic",
        side_effect=lambda *a, _n=[0]: (_n.__setitem__(0, _n[0] + 1) or _n[0] * 300.0),
    )
    from app.actions.tests.conftest import AsyncIterator
    mock_erclient_class.return_value.get_observations.side_effect = (
        lambda **kw: AsyncIterator([[{"id": "o1", "source": "src-a", "recorded_at": "2025-01-01T01:00:00Z"}]])
    )
    mock_trigger = mocker.patch("app.actions.handlers.trigger_action")
    mock_trigger.return_value = async_return_local(None)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "in_progress"
    mock_trigger.assert_called_once_with(str(er_integration_v2_provider.id), "pull_observations")


@pytest.mark.asyncio
async def test_pull_observations_self_retrigger_stops_after_no_progress_limit(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """If consecutive runs make zero progress, self-re-trigger stops (runaway guard)."""
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["continue_immediately"] = True

    from app.actions.handlers import MAX_NO_PROGRESS_RETRIES
    cursor = {
        "start": "2025-01-01T00:00:00+00:00", "end": "2025-01-05T00:00:00+00:00",
        "subwindow_days": 1, "sources": ["src-a"],
        "window_index": 0, "source_index": 0,
        "no_progress_count": MAX_NO_PROGRESS_RETRIES - 1,  # one short of the limit
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00", "backfill": cursor,
    })
    # Budget exceeded immediately (no unit completes → no_progress_count increments to the limit).
    mocker.patch("app.actions.handlers.time.monotonic", side_effect=lambda *a, _n=[0]: (_n.__setitem__(0, _n[0] + 1) or _n[0] * 10**9))
    mock_trigger = mocker.patch("app.actions.handlers.trigger_action")
    mock_trigger.return_value = async_return_local(None)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "in_progress"
    mock_trigger.assert_not_called()


@pytest.mark.asyncio
async def test_pull_observations_retrigger_failure_is_non_fatal(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """If trigger_action raises (e.g. commands topic unset), the run still returns
    in_progress — the saved cursor resumes on the next scheduled tick."""
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["continue_immediately"] = True

    cursor = {
        "start": "2025-01-01T00:00:00+00:00", "end": "2025-01-05T00:00:00+00:00",
        "subwindow_days": 1, "sources": ["src-a"],
        "window_index": 0, "source_index": 0, "no_progress_count": 0,
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00", "backfill": cursor,
    })
    mocker.patch("app.actions.handlers.time.monotonic",
                 side_effect=lambda *a, _n=[0]: (_n.__setitem__(0, _n[0] + 1) or _n[0] * 300.0))
    from app.actions.tests.conftest import AsyncIterator
    mock_erclient_class.return_value.get_observations.side_effect = (
        lambda **kw: AsyncIterator([[{"id": "o1", "source": "src-a", "recorded_at": "2025-01-01T01:00:00Z"}]])
    )
    mock_trigger = mocker.patch("app.actions.handlers.trigger_action")
    mock_trigger.side_effect = ValueError("INTEGRATION_COMMANDS_TOPIC not set")

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "in_progress"
    mock_trigger.assert_called_once()


@pytest.mark.asyncio
async def test_pull_observations_unit_failure_is_logged_and_skipped(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """A unit that raises is logged (attention) and skipped; the run still completes,
    reports units_failed, advances the watermark, and posts an activity-log warning."""
    cursor = {
        "start": "2025-01-01T00:00:00+00:00", "end": "2025-01-02T00:00:00+00:00",
        "subwindow_days": 1, "sources": ["src-bad", "src-ok"],
        "window_index": 0, "source_index": 0, "no_progress_count": 0,
    }
    mock_state_manager.get_state.return_value = async_return_local({
        "last_execution": "2024-12-01T00:00:00+00:00", "backfill": cursor,
    })

    from app.actions.tests.conftest import AsyncIterator

    def fake_get_observations(**kw):
        if kw.get("source_id") == "src-bad":
            raise RuntimeError("ER 500 on this source/window")
        return AsyncIterator([[{"id": "o1", "source": "src-ok", "recorded_at": "2025-01-01T01:00:00Z"}]])

    mock_erclient_class.return_value.get_observations.side_effect = fake_get_observations
    mock_log_activity = mocker.patch("app.actions.handlers.log_action_activity")
    mock_log_activity.return_value = async_return_local(None)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(
        integration_id=str(er_integration_v2_provider.id),
        action_id="pull_observations",
    )

    assert response["status"] == "complete"
    assert response["units_failed"] == 1
    assert response["observations_extracted"] == 1  # src-ok still forwarded
    # Watermark advanced to the window end despite the failed unit.
    final = mock_state_manager.set_state.call_args.kwargs["state"]
    assert final == {"last_execution": "2025-01-02T00:00:00+00:00"}
    # A partial-completion activity-log warning was emitted.
    titles = [c.kwargs.get("title", "") for c in mock_log_activity.call_args_list]
    assert any("skipped units" in t for t in titles)


@pytest.mark.asyncio
async def test_pull_observations_resume_round_trip_completes(
        mocker, mock_gundi_client_v2, mock_erclient_class,
        mock_get_gundi_api_key, mock_gundi_sensors_client_class, er_integration_v2_provider,
        mock_publish_event, mock_gundi_client_v2_class, mock_config_manager_er_provider
):
    """Invocation 1 yields in_progress at the budget; invocation 2 resumes from the
    persisted cursor and completes, advancing the watermark and clearing the cursor."""

    class FakeStateManager:
        def __init__(self):
            self.store = {}
        async def get_state(self, integration_id, action_id, source_id="no-source"):
            return self.store.get((integration_id, action_id, source_id), {})
        async def set_state(self, integration_id, action_id, state, source_id="no-source"):
            self.store[(integration_id, action_id, source_id)] = state
        async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
            return True
        async def delete_state(self, integration_id, action_id, source_id="no-source"):
            self.store.pop((integration_id, action_id, source_id), None)

    fake_sm = FakeStateManager()
    # Seed a fresh-run state with NO backfill cursor, force start from the config window.
    pull_obs_data = er_integration_v2_provider.get_action_config("pull_observations").data
    pull_obs_data["force_run_since_start"] = True
    pull_obs_data["start_datetime"] = "2025-01-01T00:00:00+00:00"
    pull_obs_data["end_datetime"] = "2025-01-04T00:00:00+00:00"  # 3 one-day windows
    pull_obs_data["subwindow_days"] = 1

    from app.actions.tests.conftest import AsyncIterator
    mock_erclient_class.return_value.get_observations.side_effect = (
        lambda **kw: AsyncIterator([[{"id": "o1", "source": "src-x", "recorded_at": "2025-01-01T01:00:00Z"}]])
    )

    # Budget: advance 200s per monotonic() call. Soft budget = 540*0.8 = 432s.
    # Invocation 1 completes ~1-2 units then trips the budget and yields.
    # Reset the clock between invocations so invocation 2 also gets a fresh budget.
    clock = {"t": 0.0}
    def fake_monotonic(*a):
        clock["t"] += 200.0
        return clock["t"]
    mocker.patch("app.actions.handlers.time.monotonic", side_effect=fake_monotonic)

    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.actions.handlers.state_manager", fake_sm)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    integration_id = str(er_integration_v2_provider.id)

    # Invocation 1
    r1 = await execute_action(integration_id=integration_id, action_id="pull_observations")
    assert r1["status"] == "in_progress"
    assert ("backfill" in fake_sm.store.get((integration_id, "pull_observations", "no-source"), {}))
    assert r1["units_failed"] == 0
    # Invocation 1 must have made progress but not finished all 3 windows — the
    # exact yield index depends on incidental time.monotonic() calls (event loop,
    # wait_for), so assert the robust invariant rather than a brittle exact index.
    assert 0 <= r1["window_index"] < 3

    # Keep resuming until complete (bounded loop so a bug can't hang the test).
    last = r1
    for _ in range(20):
        if last["status"] == "complete":
            break
        clock["t"] = 0.0  # fresh budget for the next invocation
        last = await execute_action(integration_id=integration_id, action_id="pull_observations")

    assert last["status"] == "complete"
    # Watermark advanced to the configured end; cursor cleared.
    final = fake_sm.store[(integration_id, "pull_observations", "no-source")]
    assert final == {"last_execution": "2025-01-04T00:00:00+00:00"}
    assert "backfill" not in final
    # Correct resume processes each of the 3 windows exactly once (no re-processing).
    assert mock_erclient_class.return_value.get_observations.call_count == 3


def _file_entry(file_id="f-1", filename="photo.jpg"):
    return {
        "id": file_id,
        "filename": filename,
        "url": f"https://er.test/api/v1.0/activity/event/e-1/file/{file_id}/",
        "file_type": "image",
    }


def _mock_er_client_for_files(mocker, content=b"jpegbytes"):
    er_client = mocker.MagicMock()
    response = mocker.MagicMock()
    response.content = content
    er_client.get_file = mocker.AsyncMock(return_value=response)
    return er_client


@pytest.mark.asyncio
async def test_forward_event_files_downloads_and_posts_new_files(mocker):
    from app.actions.handlers import _forward_event_files

    er_client = _mock_er_client_for_files(mocker)
    send_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi",
        mocker.AsyncMock(return_value={"object_id": "att-1"}),
    )

    er_event = {"id": "e-1", "files": [_file_entry("f-1"), _file_entry("f-2", "map.pdf")]}
    forwarded, seen = await _forward_event_files(
        er_client, er_event, "gundi-obj-1", "int-1", seen_file_ids=[]
    )

    assert forwarded == 2
    assert seen == ["f-1", "f-2"]
    assert send_mock.await_count == 2
    first_call = send_mock.await_args_list[0]
    assert first_call.kwargs["event_id"] == "gundi-obj-1"
    assert first_call.kwargs["attachments"] == [("photo.jpg", b"jpegbytes")]
    assert first_call.kwargs["integration_id"] == "int-1"


@pytest.mark.asyncio
async def test_forward_event_files_skips_already_seen(mocker):
    from app.actions.handlers import _forward_event_files

    er_client = _mock_er_client_for_files(mocker)
    send_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi", mocker.AsyncMock()
    )

    er_event = {"id": "e-1", "files": [_file_entry("f-1"), _file_entry("f-2")]}
    forwarded, seen = await _forward_event_files(
        er_client, er_event, "gundi-obj-1", "int-1", seen_file_ids=["f-1"]
    )

    assert forwarded == 1
    assert seen == ["f-1", "f-2"]
    send_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_forward_event_files_failure_leaves_file_unseen_for_retry(mocker):
    from app.actions.handlers import _forward_event_files

    er_client = _mock_er_client_for_files(mocker)
    er_client.get_file = mocker.AsyncMock(side_effect=Exception("boom"))
    send_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi", mocker.AsyncMock()
    )

    er_event = {"id": "e-1", "files": [_file_entry("f-1")]}
    forwarded, seen = await _forward_event_files(
        er_client, er_event, "gundi-obj-1", "int-1", seen_file_ids=[]
    )

    # Failed file is NOT marked seen → retried the next time the event is
    # updated in ER (or on a forced re-run), not on the very next pull.
    assert forwarded == 0
    assert seen == []
    send_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_forward_event_files_oversized_file_marked_seen_and_skipped(mocker):
    from app.actions.handlers import _forward_event_files, MAX_ATTACHMENT_BYTES

    er_client = _mock_er_client_for_files(mocker, content=b"x" * (MAX_ATTACHMENT_BYTES + 1))
    send_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi", mocker.AsyncMock()
    )

    er_event = {"id": "e-1", "files": [_file_entry("f-big", "huge.mp4")]}
    forwarded, seen = await _forward_event_files(
        er_client, er_event, "gundi-obj-1", "int-1", seen_file_ids=[]
    )

    # Oversized: skipped, but marked seen so it isn't re-downloaded forever.
    assert forwarded == 0
    assert seen == ["f-big"]
    send_mock.assert_not_awaited()


# ---------------------------------------------------------------------------
# action_pull_events wiring: include_attachments forwards ER event files to
# Gundi and persists seen_file_ids per event so a file is never re-sent.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_pull_events_forwards_files_when_flag_enabled(
    mocker,
    mock_erclient_class,
    mock_state_manager,
    mock_publish_event,
    er_integration_v2_provider,
):
    from app.actions.handlers import action_pull_events
    from app.actions.configurations import PullEventsConfig
    from app.actions.tests.conftest import AsyncIterator

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    # Never-seen event → new-event path.
    mock_state_manager.get_state.return_value = async_return({})

    # One event carrying one file.
    file_response = mocker.MagicMock()
    file_response.content = b"jpegbytes"
    erclient_instance = mock_erclient_class.return_value.__aenter__.return_value
    erclient_instance.get_file = mocker.AsyncMock(return_value=file_response)
    er_event = {
        "id": "er-uuid-1",
        "updated_at": "2026-07-30T00:00:00Z",
        "title": "Rhino carcass",
        "files": [{
            "id": "f-1",
            "filename": "photo.jpg",
            "url": "https://er.test/api/v1.0/activity/event/er-uuid-1/file/f-1/",
            "file_type": "image",
        }],
    }
    erclient_instance.get_events.return_value = AsyncIterator([[er_event]])

    send_events_mock = mocker.patch(
        "app.actions.handlers.send_events_to_gundi",
        mocker.AsyncMock(return_value=[{"object_id": "gundi-obj-1"}]),
    )
    send_attachments_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi",
        mocker.AsyncMock(return_value={"object_id": "att-1"}),
    )

    config = PullEventsConfig(
        start_datetime="2026-01-01T00:00:00Z", include_attachments=True
    )
    result = await action_pull_events(er_integration_v2_provider, config)

    send_events_mock.assert_awaited_once()
    send_attachments_mock.assert_awaited_once()
    assert send_attachments_mock.await_args.kwargs["event_id"] == "gundi-obj-1"
    assert send_attachments_mock.await_args.kwargs["attachments"] == [("photo.jpg", b"jpegbytes")]
    assert result["attachments_forwarded"] == 1
    # seen_file_ids persisted so the file isn't re-sent next run.
    saved_states = [c.kwargs for c in mock_state_manager.set_state.call_args_list]
    per_event_state = next(s for s in saved_states if s.get("source_id") == "er-uuid-1")
    assert per_event_state["state"]["seen_file_ids"] == ["f-1"]


@pytest.mark.asyncio
async def test_pull_events_ignores_files_when_flag_disabled(
    mocker,
    mock_erclient_class,
    mock_state_manager,
    mock_publish_event,
    er_integration_v2_provider,
):
    from app.actions.handlers import action_pull_events
    from app.actions.configurations import PullEventsConfig
    from app.actions.tests.conftest import AsyncIterator

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mock_state_manager.get_state.return_value = async_return({})

    erclient_instance = mock_erclient_class.return_value.__aenter__.return_value
    erclient_instance.get_file = mocker.AsyncMock()
    er_event = {
        "id": "er-uuid-1",
        "updated_at": "2026-07-30T00:00:00Z",
        "title": "Rhino carcass",
        "files": [{
            "id": "f-1",
            "filename": "photo.jpg",
            "url": "https://er.test/api/v1.0/activity/event/er-uuid-1/file/f-1/",
            "file_type": "image",
        }],
    }
    erclient_instance.get_events.return_value = AsyncIterator([[er_event]])

    mocker.patch(
        "app.actions.handlers.send_events_to_gundi",
        mocker.AsyncMock(return_value=[{"object_id": "gundi-obj-1"}]),
    )
    send_attachments_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi", mocker.AsyncMock()
    )

    config = PullEventsConfig(start_datetime="2026-01-01T00:00:00Z")  # flag off
    result = await action_pull_events(er_integration_v2_provider, config)

    send_attachments_mock.assert_not_awaited()
    erclient_instance.get_file.assert_not_awaited()
    assert result["attachments_forwarded"] == 0


@pytest.mark.asyncio
async def test_pull_events_forwards_late_added_file_on_seen_event(
    mocker,
    mock_erclient_class,
    mock_state_manager,
    mock_publish_event,
    er_integration_v2_provider,
):
    from app.actions.handlers import action_pull_events
    from app.actions.configurations import PullEventsConfig
    from app.actions.tests.conftest import AsyncIterator

    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    # Previously-seen event: f-1 already forwarded; ER shows a new f-2.
    mock_state_manager.get_state.return_value = async_return({
        "gundi_object_id": "gundi-obj-1",
        "updated_at": "2026-07-29T00:00:00Z",
        "title": "Rhino carcass",
        "seen_note_ids": [],
        "seen_file_ids": ["f-1"],
    })

    file_response = mocker.MagicMock()
    file_response.content = b"newbytes"
    erclient_instance = mock_erclient_class.return_value.__aenter__.return_value
    erclient_instance.get_file = mocker.AsyncMock(return_value=file_response)
    er_event = {
        "id": "er-uuid-1",
        "updated_at": "2026-07-30T00:00:00Z",  # advanced → update path runs
        "title": "Rhino carcass",
        "files": [
            {"id": "f-1", "filename": "photo.jpg",
             "url": "https://er.test/api/v1.0/activity/event/er-uuid-1/file/f-1/",
             "file_type": "image"},
            {"id": "f-2", "filename": "second.jpg",
             "url": "https://er.test/api/v1.0/activity/event/er-uuid-1/file/f-2/",
             "file_type": "image"},
        ],
    }
    erclient_instance.get_events.return_value = AsyncIterator([[er_event]])

    send_attachments_mock = mocker.patch(
        "app.actions.handlers.send_event_attachments_to_gundi",
        mocker.AsyncMock(return_value={"object_id": "att-2"}),
    )
    mocker.patch("app.actions.handlers.update_event_in_gundi", mocker.AsyncMock())

    config = PullEventsConfig(
        start_datetime="2026-01-01T00:00:00Z", include_attachments=True
    )
    result = await action_pull_events(er_integration_v2_provider, config)

    send_attachments_mock.assert_awaited_once()
    assert send_attachments_mock.await_args.kwargs["attachments"] == [("second.jpg", b"newbytes")]
    assert result["attachments_forwarded"] == 1
    saved_states = [c.kwargs for c in mock_state_manager.set_state.call_args_list]
    per_event_state = next(s for s in saved_states if s.get("source_id") == "er-uuid-1")
    assert per_event_state["state"]["seen_file_ids"] == ["f-1", "f-2"]


# ---------------------------------------------------------------------------
# Task 5: transform_observations_to_gundi_schema — resolver enrichment
# ---------------------------------------------------------------------------
from datetime import datetime, timezone
from app.actions.handlers import transform_observations_to_gundi_schema
from app.actions.source_profiles import SourceProfile, Assignment, SourceProfileResolver


class _StaticResolver:
    def __init__(self, profile):
        self._p = profile
    def resolve(self, source_uuid, recorded_at):
        from app.actions.source_profiles import resolve_source
        return resolve_source(self._p, source_uuid, recorded_at)


def test_transform_observation_enriches_with_profile():
    prof = SourceProfile(manufacturer_id="SERIAL-9", assignments=[
        Assignment(lower=datetime(2026,1,1,tzinfo=timezone.utc), upper=None, subject_name="Tau", subject_type="elephant"),
    ])
    obs = [{
        "source": "src-1",
        "recorded_at": "2026-06-01T00:00:00+00:00",
        "location": {"longitude": -72.7, "latitude": -51.7},
        "speed_kmph": 4,
    }]
    out = transform_observations_to_gundi_schema(obs, resolver=_StaticResolver(prof))
    assert out[0]["source"] == "SERIAL-9"
    assert out[0]["source_name"] == "Tau"
    assert out[0]["subject_type"] == "elephant"
    assert out[0]["location"] == {"lon": -72.7, "lat": -51.7}
    assert out[0]["additional"]["er_source_id"] == "src-1"
    assert out[0]["additional"]["speed_kmph"] == 4


def test_transform_observation_without_resolver_keeps_legacy_fallback():
    obs = [{"source": "src-1", "recorded_at": "2026-06-01T00:00:00+00:00"}]
    out = transform_observations_to_gundi_schema(obs)
    assert out[0]["source"] == "er-src-src-1"
    assert "source_name" not in out[0]
    assert out[0]["additional"]["er_source_id"] == "src-1"


def test_transform_observation_enriches_with_z_timestamp():
    prof = SourceProfile(manufacturer_id="SERIAL-Z", assignments=[
        Assignment(lower=datetime(2026,1,1,tzinfo=timezone.utc), upper=None, subject_name="Zeta", subject_type="lion"),
    ])
    obs = [{
        "source": "src-z",
        "recorded_at": "2026-06-01T00:00:00Z",
        "location": {"longitude": 10.0, "latitude": -1.0},
    }]
    out = transform_observations_to_gundi_schema(obs, resolver=_StaticResolver(prof))
    assert len(out) == 1, "Observation with Z-suffix timestamp must not be dropped"
    assert out[0]["source"] == "SERIAL-Z"
    assert out[0]["source_name"] == "Zeta"


@pytest.mark.asyncio
async def test_pull_source_window_enriches_via_resolver(mocker):
    from app.actions.tests.conftest import AsyncIterator
    from app.actions import handlers

    er = mocker.MagicMock()
    er.get_observations.return_value = AsyncIterator([[
        {"source": "src-1", "recorded_at": "2026-06-01T00:00:00+00:00",
         "location": {"longitude": 1.0, "latitude": 2.0}},
    ]])
    sent = {}

    async def fake_send(observations, integration_id):
        sent["observations"] = observations
        return {}

    mocker.patch.object(handlers, "send_observations_to_gundi", side_effect=fake_send)

    resolver = mocker.MagicMock()
    from app.actions.source_profiles import ResolvedSource
    resolver.ensure = mocker.AsyncMock()
    resolver.resolve.return_value = ResolvedSource(
        external_source_id="SERIAL-9", source_name="Tau", subject_type="elephant")

    count = await handlers._pull_source_window(
        er, "src-1", "2026-06-01T00:00:00+00:00", "2026-06-02T00:00:00+00:00",
        integration_id="int-1", resolver=resolver,
    )
    assert count == 1
    resolver.ensure.assert_awaited_once_with({"src-1"})    # exact source-UUID set computed correctly
    assert sent["observations"][0]["source"] == "SERIAL-9"
    assert sent["observations"][0]["source_name"] == "Tau"
    assert sent["observations"][0]["subject_type"] == "elephant"


# ---------------------------------------------------------------------------
# Auth type dropdown labels (PADAS/gundi-integration-earthranger#35)
# ---------------------------------------------------------------------------

def test_authenticate_config_schema_has_auth_type_display_labels():
    from app.actions.configurations import AuthenticateConfig, ERAuthenticationType

    schema = AuthenticateConfig.schema()
    auth_type = schema["properties"]["authentication_type"]

    # The enum $ref is replaced with an inline oneOf. The bare-enum definition
    # may linger in "definitions" (pydantic v1 adds definitions after
    # schema_extra), but nothing may reference it anymore.
    assert "$ref" not in str(auth_type)
    assert "allOf" not in auth_type

    # Generated Field metadata is preserved alongside the inline oneOf.
    assert auth_type["type"] == "string"
    assert auth_type["title"] == "Authentication Type"
    assert auth_type["description"] == "Type of authentication to use."
    assert auth_type["default"] == ERAuthenticationType.TOKEN.value

    # Every enum member gets a dropdown entry; known members get their
    # display labels. Deliberately not exact-dict equality, so adding a new
    # enum member doesn't break this test.
    options = {option["const"]: option["title"] for option in auth_type["oneOf"]}
    assert set(options) == {member.value for member in ERAuthenticationType}
    assert options["token"] == "Token"
    assert options["username_password"] == "Username & Password"


@pytest.mark.asyncio
async def test_auth_action_with_username_password_reports_a_rejected_password_as_rejected_credentials(
        mocker, er_integration_v2_provider, er_400_invalid_credentials_exception,
):
    """AsyncERClient.login() does not go through _call: a wrong password surfaces
    as a raw httpx.HTTPStatusError (400 invalid_grant from /oauth2/token), not
    as ERClientBadCredentials. Catching it as a generic HTTP error made the
    result say EarthRanger could not be reached, while the token method said
    the credentials were rejected for the same mistake."""
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig, ERAuthenticationType

    instance = MagicMock()
    instance.login = AsyncMock(side_effect=er_400_invalid_credentials_exception)
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)

    response = await action_auth(
        er_integration_v2_provider,
        AuthenticateConfig(authentication_type=ERAuthenticationType.USERNAME_PASSWORD, username="u", password="wrong"),
    )

    assert response["valid_credentials"] is False
    assert response["error"] == "EarthRanger rejected the credentials"


@pytest.mark.asyncio
async def test_show_permissions_error_text_does_not_echo_the_site_url(er_integration_v2_provider):
    """The same guard as action_auth and _build_er_client, from one helper:
    a submitted URL may carry a token in its path or query and must not come
    back in the result or the activity log."""
    from app.actions.handlers import action_show_permissions
    from app.actions.configurations import ShowPermissionsConfig

    integration = er_integration_v2_provider.copy(update={"base_url": "gundi-er.pamdas.org/?token=SECRET"})
    response = await action_show_permissions(integration, ShowPermissionsConfig())

    assert response["data"]["User Details"]["error"] == "Site URL is empty or invalid."
    assert "SECRET" not in str(response)


@pytest.mark.asyncio
async def test_auth_action_reports_a_token_endpoint_outage_as_unreachable(mocker, er_integration_v2_provider):
    """A 503 from /oauth2/token during an outage is not a credential problem."""
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig, ERAuthenticationType

    outage = httpx.HTTPStatusError(
        "Server error '503'", request=httpx.Request("POST", "https://gundi-er.pamdas.org/oauth2/token"),
        response=httpx.Response(503, text="upstream unavailable"),
    )
    instance = MagicMock()
    instance.login = AsyncMock(side_effect=outage)
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)

    response = await action_auth(
        er_integration_v2_provider,
        AuthenticateConfig(authentication_type=ERAuthenticationType.USERNAME_PASSWORD, username="u", password="p"),
    )

    assert response["error"] == "EarthRanger could not be reached"


@pytest.mark.parametrize(
    "auth_type,method,exc,expected",
    [
        ("USERNAME_PASSWORD", "login", "token-400", "EarthRanger rejected the credentials"),
        ("USERNAME_PASSWORD", "login", "token-503-html", "EarthRanger could not be reached"),
        ("TOKEN", "get_me", "internal-500", "EarthRanger returned an unexpected response"),
    ],
)
@pytest.mark.asyncio
async def test_show_permissions_reports_er_failures_with_the_same_fixed_text(
        mocker, er_integration_v2_provider, er_400_invalid_credentials_exception, auth_type, method, exc, expected,
):
    """show_permissions had its own error handling: a token-endpoint error
    without error_description evaluated `response.text` on the result dict
    (AttributeError, so the action 500ed), and the catch-all wrote str(e),
    with ER's response body, into the card. Same translation as action_auth."""
    from unittest.mock import AsyncMock, MagicMock
    from erclient.er_errors import ERClientInternalError
    from app.actions import handlers as handlers_module
    from app.actions.handlers import action_show_permissions
    from app.actions.configurations import ShowPermissionsConfig, ERAuthenticationType

    errors = {
        "token-400": er_400_invalid_credentials_exception,
        "token-503-html": httpx.HTTPStatusError(
            "Server error '503'", request=httpx.Request("POST", "https://gundi-er.pamdas.org/oauth2/token"),
            response=httpx.Response(503, text="<html>bad gateway</html>"),
        ),
        "internal-500": ERClientInternalError("ER Internal Server Error ON GET .../user/me.", status_code=500, response_body="secret-body"),
    }
    instance = MagicMock()
    setattr(instance, method, AsyncMock(side_effect=errors[exc]))
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)
    auth_cfg = next(c for c in er_integration_v2_provider.configurations if c.action.value == "auth")
    data = {**auth_cfg.data, "authentication_type": getattr(ERAuthenticationType, auth_type).value}
    if auth_type == "USERNAME_PASSWORD":
        data.update(username="u", password="p")
    integration = er_integration_v2_provider.copy(update={
        "configurations": [c.copy(update={"data": data}) if c.action.value == "auth" else c for c in er_integration_v2_provider.configurations],
    })

    response = await action_show_permissions(integration, ShowPermissionsConfig())

    assert response["data"]["User Details"]["error"] == expected
    assert "secret-body" not in str(response) and "bad gateway" not in str(response)


@pytest.mark.asyncio
async def test_pull_events_never_publishes_the_login_request_when_the_token_call_fails(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class, mock_get_gundi_api_key,
        mock_gundi_sensors_client_class, er_integration_v2_provider, mock_publish_event,
        mock_gundi_client_v2_class, mock_config_manager_er_provider,
):
    """erclient's _call only maps HTTP status errors around auth_headers(); a
    transport failure on the token POST (host unreachable, TCP timeout) escapes
    raw with .request intact, and on a saved integration the runner publishes
    request.content, which is the form-encoded username and password. The
    pull actions now run inside the same translating client as the reference
    actions, so what reaches the runner is a classified error with no request."""
    import json
    from gundi_core.events import IntegrationActionFailed

    token_post = httpx.Request(
        "POST", "https://gundi-er.pamdas.org/oauth2/token",
        content=b"grant_type=password&username=u&password=SECRETPASS&client_id=das_web_client",
    )
    mock_erclient_class.return_value.get_events.side_effect = httpx.ConnectError("boom", request=token_post)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(integration_id=str(er_integration_v2_provider.id), action_id="pull_events")

    body = response.body.decode()
    assert "SECRETPASS" not in body
    assert json.loads(body)["detail"]["error_type"] == "connectivity"
    published = [c.kwargs.get("event") or c.args[0] for c in mock_publish_event.call_args_list]
    failed = [e for e in published if isinstance(e, IntegrationActionFailed)]
    assert failed and all("SECRETPASS" not in e.json() for e in failed)


@pytest.mark.parametrize("method,card", [("get_event_types", "Event Categories"), ("get_subjectgroups", "Subject Groups")])
@pytest.mark.asyncio
async def test_show_permissions_secondary_fetch_errors_do_not_carry_the_er_response_body(
        mocker, er_integration_v2_provider, get_me_response, method, card,
):
    from unittest.mock import AsyncMock, MagicMock
    from erclient.er_errors import ERClientPermissionDenied
    from app.actions import handlers as handlers_module
    from app.actions.handlers import action_show_permissions
    from app.actions.configurations import ShowPermissionsConfig

    instance = MagicMock()
    instance.get_me = AsyncMock(return_value=get_me_response)
    instance.get_event_types = AsyncMock(return_value=[])
    instance.get_subjectgroups = AsyncMock(return_value=[])
    setattr(instance, method, AsyncMock(side_effect=ERClientPermissionDenied(
        "ER Forbidden ON GET https://gundi-er.pamdas.org/api/v1.0/x.", status_code=403, response_body="secret-body",
    )))
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)

    response = await action_show_permissions(er_integration_v2_provider, ShowPermissionsConfig())

    assert response["data"][card]["error"].startswith("EarthRanger denied access")
    assert "secret-body" not in str(response)


@pytest.mark.asyncio
async def test_pull_events_does_not_relabel_a_gundi_failure_as_an_earthranger_verdict(
        mocker, mock_gundi_client_v2, mock_state_manager, mock_erclient_class, mock_get_gundi_api_key,
        mock_gundi_sensors_client_class, er_integration_v2_provider, mock_publish_event,
        mock_gundi_client_v2_class, mock_config_manager_er_provider,
):
    """The pull body also talks to Gundi's Sensors API and runs connector code.
    Translating everything raised inside it turned a revoked Gundi API key
    into "EarthRanger rejected the credentials" and dropped the request URL
    that showed which side failed. Only EarthRanger's own failures are
    translated; everything else reaches the runner untouched."""
    import json

    gundi_401 = httpx.HTTPStatusError(
        "Unauthorized", request=httpx.Request("POST", "https://sensors.api.gundiservice.org/v2/events/"),
        response=httpx.Response(401, text='{"detail": "Invalid API key"}'),
    )
    mocker.patch("app.services.gundi.send_events_to_gundi", side_effect=gundi_401)
    mocker.patch("app.actions.handlers.send_events_to_gundi", side_effect=gundi_401)
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.publish_event", mock_publish_event)
    mocker.patch("app.services.action_runner.config_manager", mock_config_manager_er_provider)
    mocker.patch("app.services.action_runner._portal", mock_gundi_client_v2)
    mocker.patch("app.actions.handlers.state_manager", mock_state_manager)
    mocker.patch("app.actions.handlers.AsyncERClient", mock_erclient_class)
    mocker.patch("app.services.gundi.GundiClient", mock_gundi_client_v2_class)
    mocker.patch("app.services.gundi.GundiDataSenderClient", mock_gundi_sensors_client_class)
    mocker.patch("app.services.gundi._get_gundi_api_key", mock_get_gundi_api_key)

    response = await execute_action(integration_id=str(er_integration_v2_provider.id), action_id="pull_events")

    detail = json.loads(response.body.decode())["detail"]
    assert "EarthRanger" not in detail["error"]
    assert "sensors.api.gundiservice.org" in detail.get("request_url", ""), "the runner keeps saying which side failed"


@pytest.mark.asyncio
async def test_show_permissions_still_returns_the_card_on_an_unexpected_client_error(mocker, er_integration_v2_provider):
    """A proxy answering the token endpoint with 200 and a bogus body makes
    erclient raise TypeError from int(auth['expires_in']); the card must still
    come back with a fixed text rather than the action failing with a 500."""
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module
    from app.actions.handlers import action_show_permissions
    from app.actions.configurations import ShowPermissionsConfig

    instance = MagicMock()
    instance.get_me = AsyncMock(side_effect=TypeError("int() argument must be a string, ... not 'NoneType'"))
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)

    response = await action_show_permissions(er_integration_v2_provider, ShowPermissionsConfig())

    assert response["data"]["User Details"]["error"] == "EarthRanger returned an unexpected response"


@pytest.mark.asyncio
async def test_translated_er_failures_keep_their_traceback_in_the_local_log(mocker, er_integration_v2_provider, caplog):
    """The published traceback drops the cause on purpose, so the local log
    must hold it, or a status-less failure (a CDN 520 read as ValueError, a
    JSONDecodeError on a maintenance page) leaves nothing to diagnose."""
    import logging
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module
    from app.actions.handlers import _translating_er_client
    from app.services.errors import IntegrationBadResponseError

    instance = MagicMock()
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)

    with caplog.at_level(logging.WARNING, logger="app.actions.handlers"):
        with pytest.raises(IntegrationBadResponseError):
            async with _translating_er_client(er_integration_v2_provider):
                raise ValueError("520 is not a valid HTTPStatus")

    records = [r for r in caplog.records if r.name == "app.actions.handlers" and "EarthRanger call failed" in r.getMessage()]
    assert records and records[-1].exc_info and records[-1].exc_info[0] is ValueError


READABLE = {"events": True, "subject_tracks": True}


def _auth_client_returning_me(mocker, me):
    """Patch AsyncERClient in handlers with a client whose get_me returns me."""
    from unittest.mock import AsyncMock, MagicMock
    from app.actions import handlers as handlers_module

    instance = MagicMock()
    instance.get_me = AsyncMock(return_value=me)
    instance.login = AsyncMock(return_value=True)
    instance._get = AsyncMock(return_value={"results": []})
    client_cls = MagicMock()
    client_cls.return_value.__aenter__ = AsyncMock(return_value=instance)
    client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch.object(handlers_module, "AsyncERClient", client_cls)
    return instance


@pytest.mark.parametrize(
    "me,expected",
    [
        (
            {"username": "gundi_service_account", "first_name": "Gundi Service Account", "last_name": "", "is_active": True},
            "Gundi Service Account (gundi_service_account)",
        ),
        (
            {"username": "gundi_serviceaccount", "first_name": "Gundi", "last_name": "Service Account", "is_active": True},
            "Gundi Service Account (gundi_serviceaccount)",
        ),
        (
            {"username": "gundi_service_account", "first_name": "", "last_name": None, "is_active": True},
            "gundi_service_account",
        ),
        (
            {"username": "gundi_service_account", "first_name": " ", "last_name": " ", "is_active": True},
            "gundi_service_account",
        ),
    ],
)
@pytest.mark.asyncio
async def test_auth_action_with_token_reports_who_it_is_connected_as(mocker, er_integration_v2_provider, me, expected):
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    _auth_client_returning_me(mocker, me)

    response = await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    assert response == {"valid_credentials": True, "connected_as": expected, "capabilities": READABLE}


@pytest.mark.parametrize(
    "me,expected",
    [
        ({"username": "gundi_service_account", "first_name": "Gundi", "last_name": "", "is_active": False}, False),
        ({"username": "", "first_name": "", "last_name": "", "is_active": True}, True),
        ({"username": None, "first_name": "Gundi", "last_name": "Service Account", "is_active": True}, True),
    ],
)
@pytest.mark.asyncio
async def test_auth_action_with_token_omits_connected_as_when_inactive_or_unnamed(mocker, er_integration_v2_provider, me, expected):
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    _auth_client_returning_me(mocker, me)

    response = await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    assert response == ({"valid_credentials": True, "capabilities": READABLE} if expected
                        else {"valid_credentials": False})


@pytest.mark.asyncio
async def test_auth_action_with_username_password_does_not_report_connected_as(mocker, er_integration_v2_provider):
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig, ERAuthenticationType

    instance = _auth_client_returning_me(mocker, {"username": "u", "first_name": "U", "is_active": True})

    response = await action_auth(
        er_integration_v2_provider,
        AuthenticateConfig(authentication_type=ERAuthenticationType.USERNAME_PASSWORD, username="u", password="p"),
    )

    assert response == {"valid_credentials": True, "capabilities": READABLE}
    assert not instance.get_me.called


@pytest.mark.asyncio
async def test_auth_action_reads_one_item_and_recent_observations_by_cursor(mocker, er_integration_v2_provider):
    import datetime as dt
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    instance = _auth_client_returning_me(mocker, {"username": "u", "is_active": True})
    await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    calls = {c.args[0]: c.kwargs["params"] for c in instance._get.await_args_list}
    assert set(calls) == {"activity/events", "subjects", "observations"}
    assert all(params["page_size"] == 1 for params in calls.values())
    assert calls["observations"]["use_cursor"] == "true"
    assert calls["activity/events"]["use_cursor"] == "true"  # a numbered page counts every event
    age = dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(calls["observations"]["since"])
    assert dt.timedelta(hours=23) < age < dt.timedelta(hours=25)


@pytest.mark.parametrize("forbidden, capabilities, missing", [
    ({"activity/events"}, {"events": False, "subject_tracks": True}, "events"),
    ({"observations"}, {"events": True, "subject_tracks": False}, "subject_tracks"),
    ({"activity/events", "subjects"}, {"events": False, "subject_tracks": False}, "events, subject_tracks"),
])
@pytest.mark.asyncio
async def test_auth_action_warns_when_the_token_cannot_read_events_or_tracks(
        mocker, er_integration_v2_provider, forbidden, capabilities, missing):
    from erclient.er_errors import ERClientPermissionDenied
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    instance = _auth_client_returning_me(mocker, {"username": "u", "is_active": True})

    async def get(path, params=None):
        if path in forbidden:
            raise ERClientPermissionDenied("forbidden", status_code=403)
        return {"results": []}

    instance._get.side_effect = get
    response = await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    assert response["valid_credentials"] is True
    assert response["capabilities"] == capabilities
    assert response["warning"] == (f"This token can't read: {missing}, so fetching or sharing that data "
                                   "doesn't work with its current permissions.")


@pytest.mark.parametrize("exc", [
    httpx.ConnectError("[Errno -3] Temporary failure in name resolution"),
    ERClientException("Request to ER failed: timed out"),
])
@pytest.mark.asyncio
async def test_auth_action_keeps_valid_credentials_when_a_read_check_cannot_finish(
        mocker, er_integration_v2_provider, exc):
    """A timeout or server error on a read check says nothing about the
    credentials: they stay valid, the check is unknown (None), and no warning
    claims the token can't read it."""
    from app.actions.handlers import action_auth
    from app.actions.configurations import AuthenticateConfig

    instance = _auth_client_returning_me(mocker, {"username": "u", "is_active": True})

    async def get(path, params=None):
        if path == "observations":
            raise exc
        return {"results": []}

    instance._get.side_effect = get
    response = await action_auth(er_integration_v2_provider, AuthenticateConfig(token="abc123"))

    assert response == {"valid_credentials": True, "connected_as": "u",
                        "capabilities": {"events": True, "subject_tracks": None}}


_ACTION_DISPLAY_NAMES = {
    "auth": "Authentication",
    "pull_events": "Share Events from EarthRanger",
    "pull_observations": "Share Observations from EarthRanger",
}


@pytest.mark.parametrize("action_id,expected_title", _ACTION_DISPLAY_NAMES.items())
def test_actions_carry_their_display_names(action_id, expected_title):
    from app.actions import action_handlers

    func, _config_model, _data_model = action_handlers[action_id]

    assert func.action_title == expected_title


@pytest.mark.asyncio
async def test_registration_uses_the_action_display_names():
    from unittest.mock import AsyncMock, MagicMock
    from app.services.self_registration import register_integration_in_gundi

    gundi_client = MagicMock()
    gundi_client.register_integration_type = AsyncMock(return_value={})

    await register_integration_in_gundi(gundi_client=gundi_client, type_slug="earth_ranger")

    registered = gundi_client.register_integration_type.call_args[0][0]
    names = {action["value"]: action["name"] for action in registered["actions"]}
    for action_id, expected_title in _ACTION_DISPLAY_NAMES.items():
        assert names[action_id] == expected_title


@pytest.mark.asyncio
async def test_device_lookup_stops_the_other_reads_when_one_fails():
    """gather doesn't cancel the rest on a failure; the lookup does, so a
    failed run doesn't keep calling subjectsources in the background."""
    import asyncio
    from unittest.mock import MagicMock
    from app.actions import handlers as handlers_module

    started = []

    async def get_source_assignments(subject_ids):
        started.append(subject_ids)
        if len(started) == 1:
            raise ERClientPermissionDenied("forbidden", status_code=403)
        await asyncio.sleep(10)
        return []

    client = MagicMock()
    client.get_source_assignments = get_source_assignments
    ids = [f"s{i}" for i in range(handlers_module.SUBJECT_ID_CHUNK_SIZE * 3)]
    before = asyncio.all_tasks()
    with pytest.raises(ERClientPermissionDenied):
        await asyncio.wait_for(handlers_module._fetch_source_assignments(client, ids, concurrency=1), timeout=2)
    await asyncio.sleep(0.05)
    # The read already waiting for the slot may have started; the last one never does,
    # and nothing is left running.
    assert len(started) < 3
    assert asyncio.all_tasks() - before - {asyncio.current_task()} == set()


def test_type_description_defaults_to_the_portal_text():
    from app import settings

    assert settings.INTEGRATION_TYPE_DESCRIPTION == "Share positions, events and attachments between EarthRanger sites and partners."
