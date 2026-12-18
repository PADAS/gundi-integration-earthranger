import asyncio
import functools
import json
import datetime
import logging
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Iterable, Dict, Optional
from urllib.parse import urlparse

import httpx
import stamina
from dateutil import parser as dateutil_parser
from erclient import AsyncERClient, ERClientException, VERSION_1_0, VERSION_2_0
from erclient.er_errors import ERClientBadRequest, ERClientNotFound
from gundi_client_v2.client import GundiClient
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration
from app import settings
from app.services.utils import find_config_for_action
from app.services.state import IntegrationStateManager
from .core import ReferenceDataResponse, ReferenceOption, action_title
from .er_schema import er_site_root, fetch_prerendered_event_schema, parse_er_event_schema
from .configurations import AuthenticateConfig, EventFilterDateField, PullObservationsConfig, PullEventsConfig, \
    ERAuthenticationType, ShowPermissionsConfig, CreateEventTypeConfig, UpdateEventTypeConfig, ShowEventTypeConfig, \
    CreateEventCategoryConfig, AddChoiceOptionsConfig, ListEventTypesQuery, ListEventTypeFieldsQuery, \
    ListEventFieldValuesQuery, ListEventCategoriesQuery, ListSubjectTypesQuery, ListShareEventTypesQuery, \
    ListSubjectGroupsQuery, ListFeatureGroupsQuery, PreviewEventsShareQuery, PreviewSubjectsShareQuery, \
    SyncEventsConfig, SyncObservationsConfig
from .share_preview import ListReader, preview_events, preview_subjects, subjects_in_groups, walk_groups
from .source_profiles import SourceProfileResolver
from ..services.activity_logger import activity_logger, log_action_activity
from ..services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from ..services.redaction import redact_body
from ..services.gundi import send_events_to_gundi, send_observations_to_gundi, update_event_in_gundi, send_event_attachments_to_gundi
from ..services.action_scheduler import crontab_schedule, trigger_action

logger = logging.getLogger(__name__)


DEFAULT_CONNECT_TIMEOUT_SECONDS = 10.0
BATCH_SIZE = 100
SUBJECT_ID_CHUNK_SIZE = 25
BUDGET_FRACTION = 0.8            # fraction of MAX_ACTION_EXECUTION_TIME before yielding
MAX_NO_PROGRESS_RETRIES = 3      # self-re-trigger runaway guard
LOCK_MARGIN_SECONDS = 30         # lease TTL margin above the hard timeout
BACKFILL_LOCK_SOURCE_ID = "backfill-lock"
state_manager = IntegrationStateManager()

# Maps the operator-selected date field to the corresponding key on ER's
# event-filter blob. ER applies these independently of each other, so only
# one is set per pull.
ER_EVENT_FILTER_KEY_BY_DATE_FIELD = {
    EventFilterDateField.EVENT_TIME: "date_range",
    EventFilterDateField.CREATED_AT: "create_date",
    EventFilterDateField.UPDATED_AT: "update_date",
}


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    auth_config = action_config
    try:
        client = _build_er_client(integration, auth_config=auth_config)
    except IntegrationConfigurationError as e:
        # action_auth reports failures inside a normal result, which nothing in
        # the runner redacts; the helper's message keeps the URL out.
        return {"valid_credentials": False, "error": e.message}
    connected_as = None
    async with client as er_client:
        try:
            if auth_config.authentication_type == ERAuthenticationType.TOKEN:
                if not auth_config.token:
                    return {"valid_credentials": False, "error": "Please provide a token."}
                result = await er_client.get_me()
                # ToDo: Support doing a deeper check on permissions here or in a separate handler
                valid_credentials = result.get('is_active', False)
                if valid_credentials:
                    connected_as = _connected_as(result)
            elif auth_config.authentication_type == ERAuthenticationType.USERNAME_PASSWORD:
                if not auth_config.username or not auth_config.password:
                    return {"valid_credentials": False, "error": "Please provide both a username and a password."}
                valid_credentials = await er_client.login()
            else:
                return {"valid_credentials": False, "error": "Please select an valid authentication method."}
            capabilities = await _read_capabilities(er_client) if valid_credentials else None
        except _ER_CALL_FAILURES as e:
            # Same fixed messages the reference actions use. str(e) carries
            # ER's response body or our request (for login(), the password),
            # which must not come back in the result. login() itself raises
            # raw httpx errors (it runs outside erclient's _call), so the
            # translation handles both shapes.
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        result = {"valid_credentials": valid_credentials}
        if connected_as:
            result["connected_as"] = connected_as
        if capabilities is not None:
            result["capabilities"] = capabilities
            if missing := [name for name, ok in capabilities.items() if ok is False]:
                result["warning"] = (f"This token can't read: {', '.join(missing)}, "
                                     "so fetching or sharing that data doesn't work with its current permissions.")
        return result


async def _read_capabilities(er_client) -> dict:
    """What the credentials can read: events, and subjects with their tracks.

    ER grants subject and track access through subject-group permission sets,
    so user/me can't answer this; reading one item from each list can, and
    only a 403 means the token can't read it. Without a recent `since` and a
    cursor, ER counts the whole observations table and big sites time out."""
    recent = {
        "since": (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)).isoformat(),
        "use_cursor": "true",
    }
    subjects = await _can_read(er_client, "subjects")
    return {
        # By cursor too: a numbered page makes ER count every event on the site.
        "events": await _can_read(er_client, "activity/events", {"use_cursor": "true"}),
        "subject_tracks": subjects if subjects is not True else await _can_read(er_client, "observations", recent),
    }


async def _can_read(er_client, path: str, params: Optional[dict] = None) -> Optional[bool]:
    """True or False when ER answers; None when the check couldn't finish (a
    timeout or a server error), which says nothing about the credentials."""
    try:
        await er_client._get(path, params={"page_size": 1, **(params or {})})
    except _ER_CALL_FAILURES as e:
        if _status_of(e) == 403:
            return False
        logger.warning("auth: couldn't check read access to %s: %s", path, _failure_summary(e))
        return None
    return True


def _connected_as(er_user_details):
    """Who a token signs in as, e.g. "Gundi Service Account (gundi_service_account)",
    or just the username when the account has no name. None without a username."""
    username = (er_user_details.get("username") or "").strip()
    if not username:
        return None
    full_name = f"{er_user_details.get('first_name') or ''} {er_user_details.get('last_name') or ''}".strip()
    return f"{full_name} ({username})" if full_name else username


def _extract_user_details(er_user_details):
    """
    ER API sample user details:
        {
            "username": "gundi_service_account",
            "email": null,
            "first_name": "Gundi Service Account",
            "last_name": "",
            "role": "",
            "is_staff": false,
            "is_superuser": false,
            ...
        }
    """
    return {
        "Full Name": f"{er_user_details.get('first_name', '')} {er_user_details.get('last_name', '')}".strip(),
        "Username": er_user_details.get("username", ""),
        "Is Superuser": er_user_details.get("is_superuser", False),
    }


def _extract_global_permissions(er_user_permissions):
    """
    ER API sample permissions:
        {
            "eventcategory": [
                "view",
                "add",
                "change"
            ],
            "eventtype": [
                "change",
                "view",
                "add"
            ],
            "event": [
                "change",
                "add",
                "view"
            ],
            "message": [
                "add",
                "view",
                "change"
            ],
            "observation": [
                "delete",
                "view",
                "change",
                "add"
            ],
            ...
        }
    """
    permissions = {}
    if event_category_perm := er_user_permissions.get("eventcategory", []):
        permissions["Event Category"] = sorted(event_category_perm)
    if event_type_perm := er_user_permissions.get("eventtype", []):
        permissions["Event Type"] = sorted(event_type_perm)
    if event_perm := er_user_permissions.get("event", []):
        permissions["Event"] = sorted(event_perm)
    if message_perm := er_user_permissions.get("message", []):
        permissions["Message"] = sorted(message_perm)
    if observation_perm := er_user_permissions.get("observation", []):
        permissions["Observation"] = sorted(observation_perm)
    return permissions


def _extract_category_permissions(er_user_permissions):
    categories = {}
    not_categories = ["eventcategory", "eventtype", "event", "message", "observation", 'patrol', 'patrolconfiguration', 'tsvectormodel', 'community', 'patroltype', 'team', 'eventsource', 'person', 'notificationmethod', 'teammembership', 'eventphoto', 'eventclassfactor', 'eventdetails', 'patrolconfigurationsubjectgroup', 'eventclass', 'eventrelationshiptype', 'eventnotification', 'eventprovider', 'alertrulenotificationmethod', 'eventnote', 'eventrelatedsubject', 'alertruleeventtype', 'membershiptype', 'refreshrecreateeventdetailview', 'dummy_events', 'eventfactor', 'eventrelatedsegments', 'eventsourceevent', 'formbuilderproxy', 'eventgeometry', 'eventfilter', 'smart', 'eventattachment', 'alertrule', 'eventfile', 'eventrelationship', 'event_for_eventsource']
    for key, perms in er_user_permissions.items():
        if key not in not_categories:
            # Assume other keys are event categories
            categories[key] = sorted(perms)
    return categories


def _merge_event_categories_and_type_perms(global_category_permissions, er_event_types):
    """
        ER API sample event types:
            [
                {
                    "id": "c119f06d-a0e4-485a-af1c-af165c62317c",
                    "has_events_assigned": true,
                    "icon": "",
                    "value": "accident_rep",
                    "display": "Accident Report",
                    "ordernum": 0.0001220703125,
                    "is_collection": false,
                    "category": {
                        "id": "6b359461-aa53-4116-bf2c-04cc580de4ef",
                        "value": "monitoring",
                        "display": "Monitoring",
                        "is_active": true,
                        "ordernum": 6.0,
                        "flag": "user",
                        "permissions": [
                            "delete",
                            "read",
                            "update",
                            "create"
                        ]
                    },
                    "icon_id": "accident_rep",
                    "is_active": true,
                    "default_priority": 0,
                    "default_state": "new",
                    "geometry_type": "Point",
                    "resolve_time": null,
                    "auto_resolve": false,
                    "url": "https://gundi-dev.staging.pamdas.org/api/v1.0/activity/events/eventtypes/c119f06d-a0e4-485a-af1c-af165c62317c"
                },
                ...
            ]
        """
    categories = defaultdict(lambda: {
        "Event Types": set(),
        "Permissions": set()
    })
    for event_type in er_event_types:
        category_info = event_type.get("category", {})
        if not category_info or not category_info.get("is_active", False):
            continue  # Skip event types without a valid category
        category_name = category_info.get("display")
        category_value = category_info.get("value")
        event_type_name = event_type.get("display")
        if not category_name or not category_value or not event_type_name:
            continue  # Skip incomplete entries
        if category_value in global_category_permissions:
            if not categories[category_name]["Permissions"]:
                # Copy category permissions from global permissions
                categories[category_name]["Permissions"].update(global_category_permissions[category_value])
        else:  # If we got the event type then it has view permission at least
            categories[category_name]["Permissions"].update(["view"])
        # Add event type name to the set
        categories[category_name]["Event Types"].add(event_type_name)

    # Convert sets to lists for final output
    return {
        key: {
            "Event Types": sorted(list(value["Event Types"])),
            "Permissions": sorted(list(value["Permissions"]))
        }
        for key, value in categories.items()
    }


async def _fetch_all_event_types_v1_shape(er_client):
    """Every event type the user can see, v1 and v2 alike, in the v1 shape.

    ER's v1 and v2 list endpoints each return only their own version's types
    (see _fetch_event_type_maps), so both are fetched. v2 records carry the
    category as a bare slug; it is expanded into the nested dict v1 uses, with
    the display name from the categories endpoint. The v2 endpoint already
    leaves out inactive categories, so those are marked active.

    One failing endpoint is logged and the other's types are still returned;
    only when both fail does the error propagate.
    """
    errors = []
    event_types = []
    try:
        v1_types = await er_client.get_event_types(version=VERSION_1_0)
    except Exception as e:
        logger.warning("Could not fetch ER v1 event types: %s", _failure_summary(e))
        errors.append(e)
    else:
        event_types.extend(et for et in _as_list(v1_types) if isinstance(et, dict))

    try:
        v2_types = await er_client.get_event_types(version=VERSION_2_0)
    except Exception as e:
        logger.warning("Could not fetch ER v2 event types: %s", _failure_summary(e))
        errors.append(e)
    else:
        v2_types = [et for et in _as_list(v2_types) if isinstance(et, dict)]
        # v1 types already name their categories; seeding from them keeps a
        # v1 and a v2 type in the same category grouped together even when the
        # categories request fails.
        category_display_by_slug = {
            et["category"]["value"]: et["category"]["display"]
            for et in event_types
            if isinstance(et.get("category"), dict)
            and et["category"].get("value")
            and et["category"].get("display")
        }
        if v2_types:
            try:
                categories = await er_client.get_event_categories()
            except Exception as e:
                logger.warning("Could not fetch ER event categories: %s", _failure_summary(e))
            else:
                category_display_by_slug.update({
                    cat["value"]: cat["display"]
                    for cat in _as_list(categories)
                    if isinstance(cat, dict) and cat.get("value") and cat.get("display")
                })
        # The same final name goes on v1 types too: the categories endpoint can
        # name a category differently from v1's nested copy, and the card
        # groups by name, so one category would otherwise show twice.
        event_types = [
            {**et, "category": {
                **et["category"],
                "display": category_display_by_slug[et["category"]["value"]],
            }}
            if isinstance(et.get("category"), dict)
            and et["category"].get("value") in category_display_by_slug
            else et
            for et in event_types
        ]
        for et in v2_types:
            category_slug = et.get("category")
            if isinstance(category_slug, str) and category_slug:
                et = {**et, "category": {
                    "value": category_slug,
                    "display": category_display_by_slug.get(category_slug, category_slug),
                    "is_active": True,
                }}
            event_types.append(et)

    if len(errors) == 2:
        raise errors[-1]
    return event_types


def _extract_subject_groups(er_subject_groups):
    result = {}

    def process_group(group, parent_groups=None):
        if parent_groups is None:
            parent_groups = []

        group_name = group['name']
        subject_names = [subject['name'] for subject in group['subjects']]

        # Add subjects to current group
        if group_name not in result:
            result[group_name] = set(subject_names)
        else:
            result[group_name].update(subject_names)

        # Add subjects to all parent groups
        for parent_group in parent_groups:
            if parent_group not in result:
                result[parent_group] = set(subject_names)
            else:
                result[parent_group].update(subject_names)

        # Process subgroups recursively
        for subgroup in group['subgroups']:
            process_group(subgroup, parent_groups + [group_name])

    # Process each top-level group
    for group in er_subject_groups:
        process_group(group)

    # Convert sets to sorted lists for final output
    return {key: sorted(list(value)) for key, value in result.items()}


def _collect_group_uuids(er_subject_groups):
    """Recursively collect every subject-group UUID from a (possibly nested) tree.

    When `get_subjectgroups(flat=False)` returns a tree, subgroup UUIDs are
    only reachable by walking. Operators may legitimately want to filter by a
    sub-group UUID, so we expose all of them.
    """
    return {g["id"] for g in walk_groups(er_subject_groups) if g.get("id")}


async def action_show_permissions(integration: Integration, action_config: ShowPermissionsConfig):
    response = {
      "ui": {
        "widget": "DynamicJSONCard"
      },
      "data": {
          "User Details": {},
          "Global Permissions": {},
          "Event Categories": {},
          "Subject Groups": {}
      }
    }
    auth_config = get_authentication_config(integration=integration)
    try:
        client = _build_er_client(integration, auth_config=auth_config)
    except IntegrationConfigurationError as e:
        response["data"]["User Details"]["error"] = e.message
        return response

    async with client as er_client:
        try:  # Get user details and global permissions from the users/me endpoint
            if auth_config.authentication_type == ERAuthenticationType.TOKEN:
                er_user_details = await er_client.get_me()
            elif auth_config.authentication_type == ERAuthenticationType.USERNAME_PASSWORD:
                token_retrieved = await er_client.login()
                if not token_retrieved:
                    response["data"]["User Details"]["error"] = "Invalid credentials. Please provide a valid username and password in the authentication config."
                    return response
                er_user_details = await er_client.get_me()
            else:
                response["data"]["User Details"]["error"] = "Please select an valid authentication method."
                return response
        except Exception as e:
            # Same fixed texts as action_auth: str(e) carries ER's response
            # body or our login request, neither of which belongs in the card.
            # A catch-all on purpose: this action's contract is to return the
            # card with the error in it, whatever the client raised.
            response["data"]["User Details"]["error"] = _as_integration_error(e).message
            return response  # Cannot continue without a valid user/token
        response["data"]["User Details"] = _extract_user_details(er_user_details=er_user_details)
        user_global_permissions = er_user_details.get("permissions", {})
        response["data"]["Global Permissions"] = _extract_global_permissions(er_user_permissions=user_global_permissions)
        global_category_permissions = _extract_category_permissions(er_user_permissions=user_global_permissions)
        try:  # Get event categories and types from both the v1 and v2 endpoints
            event_types_response = await _fetch_all_event_types_v1_shape(er_client)
        except Exception as e:
            response["data"]["Event Categories"]["error"] = _as_integration_error(e).message
        else:
            response["data"]["Event Categories"] = _merge_event_categories_and_type_perms(
                global_category_permissions=global_category_permissions,
                er_event_types=event_types_response
            )
            response["data"]["Event Type Slugs"] = sorted({
                et["value"] for et in event_types_response if et.get("value")
            })
            response["data"]["Event Category Slugs"] = sorted({
                et["category"]["value"]
                for et in event_types_response
                if (et.get("category") or {}).get("value")
            })
        try:  # Get Subject Groups from the subjectgroups/ endpoint
            include_subjects_from_subgroups_in_parent = action_config.include_subjects_from_subgroups_in_parent
            subject_groups_response = await er_client.get_subjectgroups(
                flat=not include_subjects_from_subgroups_in_parent
            )
        except Exception as e:
            response["data"]["Subject Groups"]["error"] = _as_integration_error(e).message
        else:
            response["data"]["Subject Groups"] = _extract_subject_groups(er_subject_groups=subject_groups_response)
            response["data"]["Subject Group UUIDs"] = sorted(
                _collect_group_uuids(subject_groups_response)
            )
    return response


# Each Pull action and the Share action that sends the same kind of data.
SHARE_ACTION_FOR_PULL = {
    "pull_events": ("sync_events", "ER2ER Event Sharing"),
    "pull_observations": ("sync_observations", "ER2ER Observation Sharing"),
}


def _share_is_on(integration, pull_action_id: str) -> Optional[str]:
    """The title of the Share action that sends what this Pull action sends,
    when it runs on schedule for this integration.

    A connection that shares (EarthRanger to EarthRanger) has only EarthRanger
    destinations, and Share writes to them directly. If Pull also sent the same
    kind of data to Gundi, routing would deliver it to those sites a second
    time, so Pull stays quiet for that kind while its Share action is on."""
    share_action_id, title = SHARE_ACTION_FOR_PULL[pull_action_id]
    config = find_config_for_action(integration.configurations or [], share_action_id)
    return title if config and (config.data or {}).get("run_on_schedule") else None


async def _skip_because_sharing(integration, action_id: str, pull_title: str) -> Optional[dict]:
    """Skip a Pull run while its Share action is on, with a plain activity log saying why.

    The Pull watermark moves to now, so turning Share off later doesn't make
    Pull send everything Share already copied. An unfinished Pull Observations
    backfill is kept as it is, so it carries on if Share is turned off again."""
    share_title = _share_is_on(integration, action_id)
    if not share_title:
        return None
    integration_id = str(integration.id)
    state = await state_manager.get_state(integration_id=integration_id, action_id=action_id)
    if not state.get("backfill"):
        await state_manager.set_state(
            integration_id=integration_id, action_id=action_id,
            state={"last_execution": datetime.datetime.now(tz=datetime.timezone.utc).isoformat()},
        )
    await log_action_activity(
        integration_id=integration_id,
        action_id=action_id,
        level=LogLevel.INFO,
        title=(
            f"{pull_title} didn't send anything to Gundi because {share_title} is on for this connection. "
            f"{share_title} sends this site's data straight to the EarthRanger destinations."
        ),
        config_data={"share_action_on": share_title},
    )
    return {"skipped": True, "reason": "share_enabled"}


@action_title("Share Events from EarthRanger")
@activity_logger()
async def action_pull_events(integration: Integration, action_config: PullEventsConfig):
    if skipped := await _skip_because_sharing(integration, "pull_events", "Share Events from EarthRanger"):
        return skipped
    integration_id = str(integration.id)
    logger.info(
        f"Extracting events for integration {integration_id}, with config {action_config}",
    )
    total_events = 0
    execution_timestamp = datetime.datetime.now(tz=datetime.timezone.utc).isoformat()
    # Parse configurations
    pull_config = action_config
    auth_config = get_authentication_config(integration=integration)
    # Prepare the ER client to extract events
    url_parse = urlparse(integration.base_url)
    # UI root for deep-link URLs stamped onto each event's provider_metadata so
    # downstream destinations (CMORE) can render a click-through back to the
    # source ER event.
    er_ui_root = _er_ui_root(url_parse)
    # Diagnostic: surface the computed UI root so an empty value (e.g. from a
    # misconfigured base_url) explains a missing deep-link in downstream
    # destinations like CMORE.
    logger.info(
        "pull_events: integration.base_url=%r → er_ui_root=%r",
        integration.base_url, er_ui_root,
    )
    # Prepare filters to extract Data Since last execution
    state = await state_manager.get_state(
        integration_id=integration_id, action_id="pull_events"
    )
    logger.debug(
        f"State retrieved for integration {integration_id}, action pull_events:\n{state}",
    )
    last_execution = state.get("last_execution")
    if not last_execution or pull_config.force_run_since_start:
        start_datetime = pull_config.start_datetime
    else:
        start_datetime = last_execution
    # Process events in batches. Per-event state in Redis (keyed by ER event UUID)
    # distinguishes never-seen events (post as new) from previously-forwarded events
    # whose updated_at has advanced (emit one update_event per detected change).
    events_new = 0
    events_updated = 0  # distinct events that had at least one change emitted
    updates_emitted = 0  # individual update_event calls (notes + field changes)
    events_skipped_unchanged = 0
    attachments_forwarded = 0
    async with _translating_er_client(integration, auth_config=auth_config, only_er_requests=True) as earth_ranger:
        # One get_event_types() call powers two things:
        #   1) Operator-configured event_type / event_category slugs must be
        #      resolved to UUIDs before being sent in the ER filter blob —
        #      ER filters by event_type__id__in, not by slug.
        #   2) Titleless events fall back to the EventType display name.
        # Best-effort: if the lookup fails we degrade gracefully.
        event_type_maps = await _fetch_event_type_maps(
            earth_ranger, wanted_categories=pull_config.event_categories
        )
        event_type_display_by_slug = event_type_maps.display_by_slug

        # Resolve configured slugs → ER UUIDs for the filter.
        resolved_type_ids, unresolved_types = _resolve_slugs(
            pull_config.event_types, event_type_maps.id_by_slug
        )
        resolved_category_ids, unresolved_categories = _resolve_slugs(
            pull_config.event_categories, event_type_maps.category_id_by_slug
        )
        if unresolved_types or unresolved_categories:
            await log_action_activity(
                integration_id=integration_id,
                action_id="pull_events",
                title="Some configured event-type/category slugs do not exist on this ER instance",
                level=LogLevel.WARNING,
                data={
                    "unresolved_event_types": unresolved_types,
                    "unresolved_event_categories": unresolved_categories,
                },
            )
        # If the operator configured filters and NONE resolve, the safer action
        # is to skip the pull rather than silently fetch everything (which is
        # what ER does when the filter blob is dropped). Watermark is NOT
        # advanced so a fix to the typo / permission can re-pull the window.
        if pull_config.event_types and not resolved_type_ids:
            await log_action_activity(
                integration_id=integration_id,
                action_id="pull_events",
                title="No configured event_types resolved to ER UUIDs; skipping pull",
                level=LogLevel.ERROR,
                data={"configured_event_types": list(pull_config.event_types)},
            )
            return {
                "events_extracted": 0,
                "events_updated": 0,
                "updates_emitted": 0,
                "events_skipped_unchanged": 0,
                "attachments_forwarded": 0,
                "skipped_reason": "no_resolvable_event_types",
            }
        if pull_config.event_categories and not resolved_category_ids:
            await log_action_activity(
                integration_id=integration_id,
                action_id="pull_events",
                title="No configured event_categories resolved to ER UUIDs; skipping pull",
                level=LogLevel.ERROR,
                data={"configured_event_categories": list(pull_config.event_categories)},
            )
            return {
                "events_extracted": 0,
                "events_updated": 0,
                "updates_emitted": 0,
                "events_skipped_unchanged": 0,
                "attachments_forwarded": 0,
                "skipped_reason": "no_resolvable_event_categories",
            }

        # A filtered category left unresolved because the categories lookup
        # failed (not because it does not exist) must not be dropped from the
        # filter: pulling with the rest would advance the watermark past that
        # category's events for good. Skip; the watermark is NOT advanced.
        if unresolved_categories and event_type_maps.categories_backfill_failed:
            await log_action_activity(
                integration_id=integration_id,
                action_id="pull_events",
                title="Could not look up ER event categories; skipping pull",
                level=LogLevel.ERROR,
                data={"unresolved_event_categories": unresolved_categories},
            )
            return {
                "events_extracted": 0,
                "events_updated": 0,
                "updates_emitted": 0,
                "events_skipped_unchanged": 0,
                "attachments_forwarded": 0,
                "skipped_reason": "event_category_lookup_failed",
            }

        date_filter_key = ER_EVENT_FILTER_KEY_BY_DATE_FIELD[pull_config.filter_date_field]
        event_filter = {
            date_filter_key: {"lower": start_datetime}
        }
        if pull_config.end_datetime:
            event_filter[date_filter_key]["upper"] = pull_config.end_datetime
        if resolved_type_ids:
            event_filter["event_type"] = resolved_type_ids
        if resolved_category_ids:
            event_filter["event_category"] = resolved_category_ids
        json_filter = json.dumps(event_filter)
        logger.info(f"Extracting events with filter '{event_filter}'...")

        # include_notes is required: ER's events-list endpoint omits the notes
        # array unless explicitly requested, so without this each er_event comes
        # back without notes and no note update_event is ever emitted (the
        # ER-note → downstream-comment path silently never fires). include_files
        # is likewise load-bearing when attachment forwarding is on: without it,
        # event files silently aren't returned and _forward_event_files has
        # nothing to forward — the feature would silently no-op if the server
        # default ever differs from what we assume. It follows the flag so
        # flag-off connections don't pay for file payloads they never read.
        async for event_batch in earth_ranger.get_events(
            filter=json_filter, batch_size=BATCH_SIZE, include_notes=True,
            include_files=pull_config.include_attachments,
        ):
            for er_event in event_batch:
                er_event_uuid = er_event.get("id")
                if not er_event_uuid:
                    logger.warning("ER event payload missing 'id'; skipping.", extra={"event": er_event})
                    continue
                state_record = await state_manager.get_state(
                    integration_id=integration_id,
                    action_id="pull_events",
                    source_id=er_event_uuid,
                )
                if not state_record.get("gundi_object_id"):
                    # Never seen this ER event before → post it to Gundi as new.
                    transformed = transform_events_to_gundi_schema(
                        events=[er_event],
                        event_type_display_by_slug=event_type_display_by_slug,
                        er_ui_root=er_ui_root,
                    )
                    if not transformed:
                        continue
                    # Diagnostic: log what we're about to POST so a downstream
                    # destination seeing an unexpected payload (e.g. CMORE
                    # rendering provider_metadata=None) can be traced back to
                    # the ER runner's outbound shape.
                    logger.info(
                        "Posting Gundi event: er_event_uuid=%r title=%r "
                        "provider_metadata=%r",
                        er_event_uuid,
                        transformed[0].get("title"),
                        transformed[0].get("provider_metadata"),
                    )
                    response = await send_events_to_gundi(
                        events=transformed, integration_id=integration_id
                    )
                    gundi_object_id = _extract_object_id_from_post_events_response(response)
                    if not gundi_object_id:
                        logger.error(
                            "Could not extract object_id from post_events response; "
                            "skipping state persistence for this event.",
                            extra={"er_event_id": er_event_uuid, "response": response},
                        )
                        continue
                    # Forward files attached to the event (photos, documents)
                    # before persisting state: a crash between post and save
                    # re-runs this event next pull and the seen-list dedupes.
                    seen_file_ids = []
                    if pull_config.include_attachments:
                        forwarded, seen_file_ids = await _forward_event_files(
                            earth_ranger, er_event, gundi_object_id,
                            integration_id, [],
                        )
                        attachments_forwarded += forwarded
                    # Mark all existing notes as already-seen (no bulk-forward on first sight).
                    note_ids = [n["id"] for n in er_event.get("notes") or [] if n.get("id")]
                    await _save_event_state(
                        integration_id=integration_id,
                        er_event_uuid=er_event_uuid,
                        gundi_object_id=gundi_object_id,
                        er_event=er_event,
                        seen_note_ids=note_ids,
                        seen_file_ids=seen_file_ids,
                    )
                    events_new += 1
                    continue

                # Seen before. Defensive freshness check: same updated_at → no work to do.
                if state_record.get("updated_at") == er_event.get("updated_at"):
                    events_skipped_unchanged += 1
                    continue

                # Updated event → emit one update_event per detected change.
                emitted, new_seen_note_ids = await _emit_event_updates(
                    er_event=er_event,
                    state_record=state_record,
                    integration_id=integration_id,
                )
                updates_emitted += emitted
                if emitted > 0:
                    events_updated += 1
                seen_file_ids = state_record.get("seen_file_ids", [])
                if pull_config.include_attachments:
                    forwarded, seen_file_ids = await _forward_event_files(
                        earth_ranger, er_event, state_record["gundi_object_id"],
                        integration_id, seen_file_ids,
                    )
                    attachments_forwarded += forwarded
                # Refresh state to reflect what we forwarded this run.
                await _save_event_state(
                    integration_id=integration_id,
                    er_event_uuid=er_event_uuid,
                    gundi_object_id=state_record["gundi_object_id"],
                    er_event=er_event,
                    seen_note_ids=new_seen_note_ids,
                    seen_file_ids=seen_file_ids,
                )
    # Save watermark.
    state = {"last_execution": execution_timestamp}
    logger.debug(f"Saving watermark for integration {integration}, action pull_events:\n{state}")
    await state_manager.set_state(
        integration_id=integration_id,
        action_id="pull_events",
        state=state
    )
    logger.info(
        f"pull_events done. new={events_new} updated={events_updated} "
        f"updates_emitted={updates_emitted} skipped_unchanged={events_skipped_unchanged} "
        f"attachments_forwarded={attachments_forwarded}"
    )
    return {
        "events_extracted": events_new,
        "events_updated": events_updated,
        "updates_emitted": updates_emitted,
        "events_skipped_unchanged": events_skipped_unchanged,
        "attachments_forwarded": attachments_forwarded,
    }


@action_title("Share Observations from EarthRanger")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    if skipped := await _skip_because_sharing(integration, "pull_observations", "Share Observations from EarthRanger"):
        return skipped
    integration_id = str(integration.id)
    logger.info(
        f"Extracting observations for integration {integration_id}, with config {action_config}",
    )
    execution_timestamp = datetime.datetime.now(tz=datetime.timezone.utc).isoformat()
    pull_config = action_config
    auth_config = get_authentication_config(integration=integration)

    start_monotonic = time.monotonic()
    soft_budget = settings.MAX_ACTION_EXECUTION_TIME * BUDGET_FRACTION

    async with _translating_er_client(integration, auth_config=auth_config, only_er_requests=True) as earth_ranger:
        # Mutual exclusion: a long backfill may still be running when the next
        # scheduled tick fires. Without the lease, both would process the same
        # cursor units concurrently (duplicate sends + cursor races).
        if not await _acquire_backfill_lease(integration_id):
            return _skip_quietly(
                integration_id, "pull_observations",
                reason="backfill_in_progress",
                message="Skipping 'pull_observations': another run holds the backfill lease.",
                log_level=logging.INFO,
            )
        try:
            # One resolver per run: lazily fetches + caches per-source profiles
            # (manufacturer_id, subject assignment history) so observations are
            # labelled with the device's natural id and time-correct subject name.
            resolver = SourceProfileResolver(earth_ranger, integration_id=integration_id)
            state = await state_manager.get_state(
                integration_id=integration_id, action_id="pull_observations"
            )
            cursor = state.get("backfill")
            last_execution = state.get("last_execution")

            if cursor is None:
                # Fresh run: compute the window and resolve the source list once.
                last = state.get("last_execution")
                if not last or pull_config.force_run_since_start:
                    window_start = pull_config.start_datetime
                else:
                    window_start = last
                window_end = pull_config.end_datetime or execution_timestamp

                source_id_set = await _resolve_source_ids(
                    earth_ranger,
                    group_ids=pull_config.subject_group_ids,
                    integration_id=integration_id,
                )
                if pull_config.subject_group_ids and not source_id_set:
                    await log_action_activity(
                        integration_id=integration_id,
                        action_id="pull_observations",
                        title="Configured subject groups resolved to zero active sources",
                        level=LogLevel.ERROR,
                        data={"subject_group_ids": pull_config.subject_group_ids},
                    )
                    # Watermark intentionally NOT advanced; operator fix re-pulls.
                    return {
                        "status": "skipped_no_sources",
                        "observations_extracted": 0,
                        "filter_active": True,
                        "sources_resolved": 0,
                    }
                cursor = _build_backfill_cursor(
                    start=window_start,
                    end=window_end,
                    subwindow_days=pull_config.subwindow_days,
                    source_ids=source_id_set,
                )

            filter_active = cursor["sources"] != [None]
            subwindows = _iter_subwindows(
                cursor["start"], cursor["end"], cursor["subwindow_days"]
            )

            total_observations = 0
            units_completed = 0
            wi = cursor["window_index"]
            si = cursor["source_index"]

            while wi < len(subwindows):
                w_start, w_end = subwindows[wi]
                while si < len(cursor["sources"]):
                    # Yield before starting a unit if the soft budget is spent.
                    if time.monotonic() - start_monotonic >= soft_budget:
                        cursor["window_index"] = wi
                        cursor["source_index"] = si
                        # Tracks consecutive zero-progress yields. Only consulted
                        # by the self-re-trigger guard below (continue_immediately);
                        # in scheduler-driven mode the scheduler cadence is the brake.
                        cursor["no_progress_count"] = (
                            cursor.get("no_progress_count", 0) + 1
                            if units_completed == 0 else 0
                        )
                        await _save_backfill_cursor(
                            integration_id, last_execution=last_execution, cursor=cursor
                        )
                        logger.info(
                            "pull_observations yielding (budget): window %d/%d source %d/%d",
                            wi, len(subwindows), si, len(cursor["sources"]),
                        )
                        # Opt-in: immediately re-trigger the next chunk via PubSub,
                        # unless we're making no progress (runaway guard). Under
                        # TRIGGER_ACTIONS_ALWAYS_SYNC (local/test), the re-triggered
                        # run is a no-op: it runs inline before this run's finally
                        # releases the lease, so it skips on the held lease.
                        if pull_config.continue_immediately:
                            if cursor["no_progress_count"] < MAX_NO_PROGRESS_RETRIES:
                                try:
                                    await trigger_action(integration_id, "pull_observations")
                                except Exception as exc:
                                    # Cursor is already saved; a failed re-trigger is
                                    # non-fatal — the next scheduled tick resumes from it.
                                    logger.warning(
                                        "pull_observations: re-trigger failed (%s); next "
                                        "chunk will resume on the scheduled tick.",
                                        exc,
                                        extra={"attention_needed": True},
                                    )
                            else:
                                logger.warning(
                                    "pull_observations not re-triggering: %d consecutive "
                                    "no-progress runs (runaway guard).",
                                    cursor["no_progress_count"],
                                    extra={"attention_needed": True},
                                )
                        return {
                            "status": "in_progress",
                            "observations_extracted": total_observations,
                            "units_failed": cursor.get("units_failed", 0),
                            "window_index": wi,
                            "source_index": si,
                            "filter_active": filter_active,
                            "sources_resolved": len(cursor["sources"]) if filter_active else None,
                        }
                    source = cursor["sources"][si]
                    try:
                        total_observations += await _pull_source_window(
                            earth_ranger, source, w_start, w_end,
                            integration_id=integration_id, resolver=resolver,
                        )
                    except Exception as e:
                        # Don't wedge the backfill on one bad unit: log loudly and
                        # advance past it (at-least-once; operator can re-pull).
                        cursor["units_failed"] = cursor.get("units_failed", 0) + 1
                        logger.error(
                            "pull_observations unit failed (source=%r window=%s..%s): %s",
                            source, w_start, w_end, e,
                            extra={"attention_needed": True},
                        )
                    si += 1
                    units_completed += 1
                    cursor["window_index"] = wi
                    cursor["source_index"] = si
                    await _save_backfill_cursor(
                        integration_id, last_execution=last_execution, cursor=cursor
                    )
                si = 0
                wi += 1

            # All units done → advance the watermark to the window end and clear
            # the cursor (drops "backfill", sets last_execution).
            units_failed = cursor.get("units_failed", 0)
            # Advance the watermark first (durable record of completion) so a
            # failure publishing the warning below can't force a full re-run.
            await state_manager.set_state(
                integration_id=integration_id,
                action_id="pull_observations",
                state={"last_execution": cursor["end"]},
            )
            if units_failed:
                await log_action_activity(
                    integration_id=integration_id,
                    action_id="pull_observations",
                    title="Observation backfill completed with skipped units",
                    level=LogLevel.WARNING,
                    data={"units_failed": units_failed, "window_end": cursor["end"]},
                )
            logger.info(
                f"Extracted {total_observations} observations for integration {integration}."
            )
            return {
                "status": "complete",
                "observations_extracted": total_observations,
                "units_failed": units_failed,
                "filter_active": filter_active,
                "sources_resolved": len(cursor["sources"]) if filter_active else None,
            }
        finally:
            await _release_backfill_lease(integration_id)


async def _fetch_source_assignments(er_client, subject_ids, *, integration_id=None,
                                    concurrency=1, report=None):
    """Fetch subjectsources for many subjects, chunked to keep URLs short and
    each response within a single page.

    ER's ``subjectsources`` endpoint is a single (non-paginated) request: a huge
    ``subjects=`` query string risks a 414, and a response large enough to
    paginate would be silently truncated. Chunking subjects into small groups
    sidesteps both. As a safety net we WARN if any chunk response still carries a
    ``next`` (the single-page assumption breaking), and we capture diagnostics on
    unexpected/malformed shapes (problem (b)).

    ``concurrency`` chunks are requested at a time (the pull reads them one by
    one; the share preview runs inside Save, so it reads a few at once). When
    ``report`` is given, ``report["incomplete"]`` is set if any chunk may have
    left assignments out (a further page, an unexpected shape, a malformed record).
    """
    assignments = []
    malformed = 0
    chunks = list(_chunked(subject_ids, SUBJECT_ID_CHUNK_SIZE))
    gate = asyncio.Semaphore(max(1, concurrency))

    async def fetch(chunk):
        async with gate:
            return await er_client.get_source_assignments(subject_ids=chunk)

    tasks = [asyncio.ensure_future(fetch(chunk)) for chunk in chunks]
    try:
        responses = await asyncio.gather(*tasks)
    except BaseException:
        # gather doesn't cancel the rest when one read fails; stop them here so
        # a failed run doesn't keep calling subjectsources in the background.
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise

    def incomplete():
        if report is not None:
            report["incomplete"] = True

    for chunk, raw in zip(chunks, responses):
        if isinstance(raw, dict):
            if raw.get("next"):
                incomplete()
                logger.warning(
                    "subjectsources chunk returned a paginated 'next' "
                    "(count=%s, chunk_size=%d) — sources may be dropped; "
                    "lower SUBJECT_ID_CHUNK_SIZE.",
                    raw.get("count"), len(chunk),
                    extra={"attention_needed": True},
                )
            records = raw.get("results", [])
        elif isinstance(raw, list):
            records = raw
        else:
            incomplete()
            logger.warning(
                "Unexpected subjectsources response type %s: %.200r",
                type(raw).__name__, raw,
                extra={"attention_needed": True},
            )
            records = []
        if records:
            logger.debug(
                "subjectsources chunk: response_type=%s records=%d sample=%r",
                type(raw).__name__, len(records), records[0],
            )
        for rec in records:
            if isinstance(rec, dict) and rec.get("source"):
                assignments.append(rec)
            else:
                malformed += 1
                incomplete()
                logger.warning(
                    "Skipping malformed subjectsource record: %r", rec,
                    extra={"attention_needed": True},
                )
    if malformed and integration_id:
        await log_action_activity(
            integration_id=integration_id,
            action_id="pull_observations",
            title="Some source-assignment records were malformed and skipped",
            level=LogLevel.WARNING,
            data={"malformed_count": malformed},
        )
    return assignments


async def _resolve_source_ids(er_client, group_ids, *, integration_id=None):
    """Resolve subject-group UUIDs to a set of source UUIDs.

    Walks ER's subjectgroup tree recursively (flat=False). When a matched UUID
    is found, every descendant subject is included. Then resolves the subjects'
    current source assignments via ``_fetch_source_assignments`` (chunked, so a
    large subject list neither overruns the URL nor drops paginated rows).
    """
    if not group_ids:
        return set()

    groups = _as_list(await er_client.get_subjectgroups(flat=False))
    # The share preview resolves picked groups with the same function.
    subject_ids = {str(s["id"]) for s in subjects_in_groups(groups, group_ids)}

    if not subject_ids:
        return set()

    assignments = await _fetch_source_assignments(
        er_client, sorted(subject_ids), integration_id=integration_id
    )
    return {str(a["source"]) for a in assignments if a.get("source")}


async def _acquire_backfill_lease(integration_id):
    """Acquire the per-(integration, pull_observations) lease.

    Returns True if this invocation may proceed, False if another invocation
    currently holds it. The TTL is the crash backstop: because the handler is
    hard-killed by asyncio.wait_for at MAX_ACTION_EXECUTION_TIME, a run can never
    outlive its own lease. Fails OPEN on a state-store error (a rare duplicate is
    cheaper than turning a benign no-op into a crash).
    """
    ttl = int(settings.MAX_ACTION_EXECUTION_TIME) + LOCK_MARGIN_SECONDS
    # NOTE: state_manager.set_if_absent retries on redis.RedisError (stamina),
    # so a hard Redis outage delays this fail-open path by the retry budget.
    try:
        return await state_manager.set_if_absent(
            integration_id=integration_id,
            action_id="pull_observations",
            source_id=BACKFILL_LOCK_SOURCE_ID,
            ttl_seconds=ttl,
        )
    except Exception as e:
        logger.warning(
            "Backfill lease acquire failed (%s); proceeding without lease.", e
        )
        return True


async def _release_backfill_lease(integration_id):
    """Release the lease. Best-effort: if this fails, the TTL expires it."""
    try:
        await state_manager.delete_state(
            integration_id=integration_id,
            action_id="pull_observations",
            source_id=BACKFILL_LOCK_SOURCE_ID,
        )
    except Exception as e:
        logger.warning(
            "Backfill lease release failed (%s); TTL will expire it.", e
        )


def _skip_quietly(integration_id, action_id, *, reason, message, log_level=logging.INFO):
    """Record an expected pull-action skip in the local log only.

    Mirrors ``app.services.action_runner._skip_quietly`` (defined locally to
    avoid a circular import: action_runner imports app.actions at module load).
    Used when an overlapping invocation finds the backfill lease already held —
    an expected, steady-state no-op kept out of the portal activity feed.
    """
    logger.log(log_level, f"{message} (integration '{integration_id}')")
    return {"skipped": True, "reason": reason}


def _build_backfill_cursor(*, start, end, subwindow_days, source_ids):
    """Snapshot the work definition + zeroed progress for a new backfill run.

    ``source_ids`` is snapshotted (sorted) so the unit sequence is stable across
    resumes. An empty set means "no group filter" → a single ``None`` source,
    i.e. one whole-instance fetch per sub-window.
    """
    sources = sorted(source_ids) if source_ids else [None]
    return {
        "start": start,
        "end": end,
        "subwindow_days": int(subwindow_days or 1),
        "sources": sources,
        "window_index": 0,
        "source_index": 0,
        "no_progress_count": 0,
    }


async def _save_backfill_cursor(integration_id, *, last_execution, cursor):
    """Persist the cursor alongside the (unchanged) watermark.

    The watermark is only advanced on completion; until then it is preserved so
    a failure never loses the previously-confirmed window.
    """
    state = {"backfill": cursor}
    if last_execution is not None:
        state["last_execution"] = last_execution
    await state_manager.set_state(
        integration_id=integration_id,
        action_id="pull_observations",
        state=state,
    )


async def _pull_source_window(er_client, source, start, end, *, integration_id, resolver=None):
    """Drain one (source × sub-window) unit and forward to Gundi.

    ``source=None`` means no source filter (whole instance for the window).
    Returns the number of observations forwarded. ER filters server-side, so no
    client-side source filtering is needed. ``er_client`` must already be an
    entered/open client session (call within ``async with er_client``).

    When ``resolver`` is given, each batch's source UUIDs are prefetched (so the
    resolver caches per-source profiles) and passed into the transform to enrich
    observations with ``manufacturer_id``/``source_name``/``subject_type``.
    """
    params = {"start": start, "end": end, "batch_size": BATCH_SIZE}
    if source is not None:
        params["source_id"] = source
    sent = 0
    async for observation_batch in er_client.get_observations(**params):
        if resolver is not None:
            await resolver.ensure({o.get("source") for o in observation_batch if o.get("source")})
        transformed = transform_observations_to_gundi_schema(
            observations=observation_batch, resolver=resolver
        )
        if not transformed:
            continue
        logger.info(f"Sending {len(transformed)} observations to Gundi...")
        await send_observations_to_gundi(observations=transformed, integration_id=integration_id)
        sent += len(transformed)
    return sent


# Auxiliary functions

def _as_list(response):
    """Normalize an ER list response to a plain list of records.

    ER list endpoints (via AsyncERClient, which unwraps the ``data`` envelope)
    return EITHER a flat list OR a paginated envelope
    ``{"count", "next", "previous", "results": [...]}``. Iterating the envelope
    directly walks its string keys and raises
    ``AttributeError: 'str' object has no attribute 'get'``, so every
    list-consuming caller must normalize through here first.

    Note: only the first page is returned — callers that need every page must
    paginate explicitly (the non-generator erclient getters do a single
    request).
    """
    if isinstance(response, dict):
        return response.get("results", [])
    return response or []


def _chunked(seq, size):
    """Yield successive ``size``-length chunks (lists) from ``seq``."""
    seq = list(seq)
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


def _parse_iso(value):
    """Parse an ISO-8601 string (tolerant of ER's no-colon offsets and 'Z')."""
    return dateutil_parser.isoparse(value)


def _ensure_utc(dt):
    """Treat a naive datetime as UTC so naive/aware comparisons never raise."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=datetime.timezone.utc)
    return dt


def _to_iso(dt):
    """Render a datetime back to ISO-8601."""
    return dt.isoformat()


def _iter_subwindows(start_iso, end_iso, subwindow_days):
    """Return ascending half-open ``[start, end)`` sub-windows as ISO pairs.

    The window list is deterministic given (start, end, subwindow_days), so a
    resumed run regenerates the exact same units and continues by index.
    Returns an empty list when ``start`` is not before ``end``.
    """
    days = max(1, int(subwindow_days or 1))
    start = _ensure_utc(_parse_iso(start_iso))
    end = _ensure_utc(_parse_iso(end_iso))
    delta = datetime.timedelta(days=days)
    windows = []
    cur = start
    while cur < end:
        nxt = min(cur + delta, end)
        windows.append((_to_iso(cur), _to_iso(nxt)))
        cur = nxt
    return windows


def get_authentication_config(integration):
    configurations = integration.configurations
    auth_action_config = find_config_for_action(
        configurations=configurations,
        action_id='auth'
    )
    if not auth_action_config:
        # A configuration error, not an EarthRanger verdict: the runner forwards
        # it on the ephemeral path (422) so the portal wizard can act on it.
        # No integration id in the message; the runner logs that itself.
        raise IntegrationConfigurationError(
            "Authentication settings are missing. Please fix the integration setup in the portal."
        )
    return AuthenticateConfig.parse_obj(auth_action_config.data)


@dataclass
class EventTypeMaps:
    """Three lookup tables derived from a single ER get_event_types() call.

    - ``display_by_slug``: slug → human-readable display name. Used as the
      title fallback when an ER event has no title of its own.
    - ``id_by_slug``: slug → ER EventType UUID. ER's events endpoint filters
      by ``event_type__id__in`` (UUIDs), not by slug, so operator-supplied
      slugs must be resolved before being sent in the filter blob.
    - ``category_id_by_slug``: category slug → ER EventCategory UUID. Same
      story for ``event_type__category__id__in``.
    - ``category_slug_by_type_slug``: event-type slug → its category slug.
      Used by the ``list_event_types`` reference action to group options by
      category. v1 carries this as the nested category dict's ``value``; v2
      carries it as a bare string.
    - ``category_display_by_slug``: category slug → human-readable display
      name. Same reference-action grouping use as above.
    - ``v2_slugs``: event-type slugs that came from the v2 endpoint. Used by
      the ``list_event_types`` reference action to offer only v2 event
      types — ER's v2 pre-rendered schema endpoint 404s for classic v1
      event types, which would dead-end the list_event_type_fields /
      list_event_field_values cascade, so reference actions don't offer
      them at all.
    """
    display_by_slug: Dict[str, str] = field(default_factory=dict)
    id_by_slug: Dict[str, str] = field(default_factory=dict)
    category_id_by_slug: Dict[str, str] = field(default_factory=dict)
    category_slug_by_type_slug: Dict[str, str] = field(default_factory=dict)
    category_display_by_slug: Dict[str, str] = field(default_factory=dict)
    v2_slugs: set = field(default_factory=set)
    # True when the categories endpoint was needed (a wanted category was
    # unresolved) and the call failed; the pull then cannot tell a missing
    # category from a lookup outage.
    categories_backfill_failed: bool = False


def _failure_summary(exc: Exception) -> str:
    """Type and status only, for log lines about best-effort ER calls: str(exc)
    carries ER's response body (or, for a login failure, our request)."""
    status = _status_of(exc)
    return f"{type(exc).__name__} (status {status})" if status else type(exc).__name__


async def _fetch_event_type_maps(
    er_client,
    *,
    strict_v2: bool = False,
    wanted_categories: Optional[Iterable[str]] = None,
    all_categories: bool = False,
) -> EventTypeMaps:
    """Build slug→display, slug→type_id, and category_slug→category_id maps.

    ER's EventType has a ``version`` field — each type is exclusively v1 OR
    v2 — and the two list endpoints filter to their own version only:

    - ``GET /api/v1.0/activity/events/eventtypes``  (filter: version=v1)
    - ``GET /api/v2.0/activity/eventtypes``         (filter: version=v2)

    Neither endpoint returns the other version's types, so we query both and
    merge. v1 responses carry a nested category dict (`id`, `value`, ...);
    v2 responses carry only the category slug, so a category holding only v2
    types gets no UUID or display name from either listing. The canonical
    ``GET /activity/events/categories`` (inactive included) fills those in,
    and is called only when needed: ``all_categories=True`` (list_event_types
    groups every v2 type by category name), or a slug in
    ``wanted_categories`` (the pull's event_categories filter) that the
    listings did not resolve. Its display names win over v1's nested copies;
    v1's category ids are kept.

    All three fetches are best-effort and logged independently — a 403 on
    one doesn't break the others. If everything fails, all maps are empty;
    downstream callers treat that as the "skip the pull" signal. The
    reference path (list_event_types) passes strict_v2=True: it offers only
    v2 slugs, so the v2 fetch is load-bearing there and any failure of it
    (bad credentials, a 5xx, a rate limit, a network error) propagates, where
    an empty result would render as an empty dropdown with a 200. The v1 and
    categories fetches only enrich grouping and stay best-effort, so a role
    denied on the legacy endpoint still gets its dropdown.
    """
    maps = EventTypeMaps()

    # v2 first: on the reference path it is the load-bearing fetch, and running
    # it after the best-effort v1 fetch meant a wrong password or a down site
    # paid the identical failure twice (two token round trips, or two connect
    # timeouts) before the error surfaced.
    try:
        v2_types = await er_client.get_event_types(version=VERSION_2_0)
    except Exception as e:
        if strict_v2:
            raise
        logger.warning(
            "Could not fetch ER v2 event types: %s. Slug→UUID resolution will fall back to v1-only results.",
            _failure_summary(e),
        )
    else:
        for et in _as_list(v2_types):
            # v2 carries category as a bare slug, not as a nested object —
            # we resolve category UUIDs separately below.
            if isinstance(et, dict):
                _absorb_event_type(maps, et, with_category=False, is_v2=True)

    try:
        v1_types = await er_client.get_event_types(version=VERSION_1_0)
    except Exception as e:
        logger.warning(
            "Could not fetch ER v1 event types: %s. Slug→UUID resolution will fall back to v2-only results.",
            _failure_summary(e),
        )
    else:
        for et in _as_list(v1_types):
            if isinstance(et, dict):
                _absorb_event_type(maps, et, with_category=True)

    # The v1 listing only carries categories that hold v1 types, so a category
    # whose types are all v2 (e.g. the CMORE connector's generated
    # cmore_<group>) is missing even when the map is not empty. Backfill from
    # the categories endpoint, but only when a caller needs it.
    missing = [slug for slug in (wanted_categories or []) if slug not in maps.category_id_by_slug]
    if all_categories or missing:
        try:
            categories = await er_client.get_event_categories(include_inactive=True)
        except Exception as e:
            maps.categories_backfill_failed = True
            logger.warning(
                "Could not fetch ER event categories: %s. %s",
                _failure_summary(e),
                f"Unresolved event_category filter slugs: {missing}." if missing
                else "Event types will not be grouped by category.",
            )
        else:
            for cat in _as_list(categories):
                if not isinstance(cat, dict):
                    continue
                cat_slug = cat.get("value")
                cat_id = cat.get("id")
                if cat_slug and cat_id:
                    maps.category_id_by_slug.setdefault(cat_slug, cat_id)
                if cat_slug and cat.get("display"):
                    maps.category_display_by_slug[cat_slug] = cat["display"]

    return maps


def _absorb_event_type(maps: EventTypeMaps, et: dict, *, with_category: bool, is_v2: bool = False) -> None:
    """Merge one ER event-type record into the shared maps.

    Uses ``setdefault`` so v1 and v2 entries for the same slug (shouldn't
    happen — version is exclusive — but be defensive) don't clobber each
    other; first-seen wins.
    """
    slug = et.get("value")
    if not slug:
        return
    if et.get("display"):
        maps.display_by_slug.setdefault(slug, et["display"])
    if et.get("id"):
        maps.id_by_slug.setdefault(slug, et["id"])
    if is_v2:
        maps.v2_slugs.add(slug)
    category = et.get("category")
    if isinstance(category, dict):
        # v1: nested category object with its own slug/id/display.
        cat_slug = category.get("value")
        cat_id = category.get("id")
        if cat_slug:
            maps.category_slug_by_type_slug.setdefault(slug, cat_slug)
            if category.get("display"):
                maps.category_display_by_slug.setdefault(cat_slug, category["display"])
        if with_category and cat_slug and cat_id:
            maps.category_id_by_slug.setdefault(cat_slug, cat_id)
    elif isinstance(category, str) and category:
        # v2: category is a bare slug string; no display name or UUID here.
        # _fetch_event_type_maps backfills both from the categories endpoint
        # when a caller needs them.
        maps.category_slug_by_type_slug.setdefault(slug, category)


def _resolve_slugs(configured_slugs, slug_to_id):
    """Split ``configured_slugs`` into (resolved_ids, unresolved_slugs).

    Used for both event_types and event_categories — same shape on both sides.
    """
    resolved = []
    unresolved = []
    for slug in configured_slugs:
        if slug in slug_to_id:
            resolved.append(slug_to_id[slug])
        else:
            unresolved.append(slug)
    return resolved, unresolved


def _er_ui_root(url_parse) -> str:
    """Strip path/query/fragment from a parsed ER integration base URL,
    leaving just ``scheme://netloc`` (so ports survive). Returns an empty
    string if the URL is unparseable, which downstream code treats as
    "skip the deep-link" rather than emitting a malformed URL.
    """
    if not (url_parse.scheme and url_parse.netloc):
        return ""
    return f"{url_parse.scheme}://{url_parse.netloc}"


def _reporter_display_name(reported_by) -> Optional[str]:
    """Display name for an ER event's ``reported_by``, or None.

    ER serializes the reporter as a user (``accounts.user``: username, first
    and last name) or a subject (``observations.subject``: name). A user is
    shown as "First Last", falling back to the username; a subject as its
    name. Anything else (None, a bare id, an object with no usable name)
    yields None so no provider_metadata key is emitted.
    """
    if not isinstance(reported_by, dict):
        return None
    full_name = " ".join(
        part.strip() for part in (reported_by.get("first_name"), reported_by.get("last_name"))
        if isinstance(part, str) and part.strip()
    )
    for candidate in (full_name, reported_by.get("username"), reported_by.get("name")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


def transform_events_to_gundi_schema(events, event_type_display_by_slug=None, er_ui_root=None):
    """Map an ER event payload list to the Gundi sensors-API event schema.

    ``event_type_display_by_slug`` is an optional {slug: display} map used as
    the title fallback when the ER event has no title of its own. If omitted
    or the slug isn't in the map, falls through to the slug itself — matching
    the prior behavior.

    ``er_ui_root`` is an optional ``scheme://netloc`` string for the ER web
    UI. When supplied, each transformed event's ``provider_metadata.source_event_url``
    points at the source ER event so downstream destinations can render a
    click-through cross-reference. Requires gundi-core 1.12.0+ (the
    ``Event.provider_metadata`` field) and a cdip serializer that accepts it.
    """
    display_map = event_type_display_by_slug or {}
    transformed_data = []
    for event in events:
        try:
            transformed_event = {}
            # Set base fields
            event_type = event.get("event_type")
            if event_type:
                transformed_event["event_type"] = event_type
                # ER events have no per-device source; use the event_type as the
                # source so Gundi groups them sensibly (external_source_id)
                # rather than defaulting everything to "default-source".
                transformed_event["source"] = event_type
            # Prefer the ER event's own title; otherwise fall back to the
            # event-type display name; otherwise the slug; otherwise nothing.
            title = event.get("title") or display_map.get(event_type) or event_type
            if title:
                transformed_event["title"] = title
            # Use the event's own time, not created_at (which is the save
            # time) — CMORE shows recorded_at as the event's dateOccurred.
            if recorded_at := event.get("time") or event.get("created_at"):
                transformed_event["recorded_at"] = recorded_at
            if geometry := event.get("geojson"):
                transformed_event["geometry"] = geometry
            if event_details := event.get("event_details"):
                transformed_event["event_details"] = event_details
            if location := event.get("location"):
                transformed_event["location"] = {
                    "lon": location.get("longitude"),
                    "lat": location.get("latitude")
                }
            # Provider-side metadata surfaced by downstream destinations
            # (e.g. CMORE renders the deep-link as a comment and the serial
            # number in the event title). Each piece is only added when
            # available, and Event has no `additional` field, so this is the
            # channel for passing through provider context like serial_number.
            provider_metadata = {}
            er_event_id = event.get("id")
            if er_ui_root and er_event_id:
                provider_metadata["source_event_url"] = f"{er_ui_root}/events/{er_event_id}"
            serial_number = event.get("serial_number")
            if serial_number is not None:
                provider_metadata["serial_number"] = serial_number
            # The original reporter, so a destination can attribute the event
            # to the person or subject who reported it in ER rather than to
            # the integration's own account (CMORE puts it in a tag field or
            # the source comment).
            reported_by = _reporter_display_name(event.get("reported_by"))
            if reported_by:
                provider_metadata["reported_by"] = reported_by
            if provider_metadata:
                transformed_event["provider_metadata"] = provider_metadata
            # Save other fields in additional
            transformed_event["additional"] = {
                key: value for key, value in event.items()
                if key not in transformed_event.keys()
            }
        except Exception as e:
            logger.error(
                f"Error transforming event {event}: {e}",
                extra={"attention_needed": True}
            )
            continue
        else:
            transformed_data.append(transformed_event)
    return transformed_data


def transform_observations_to_gundi_schema(observations, resolver=None):
    transformed_data = []
    for observation in observations:
        try:
            transformed_observation = {}
            recorded_at = observation.get("recorded_at")
            if recorded_at:
                transformed_observation["recorded_at"] = recorded_at
            source_uuid = observation.get("source")
            if source_uuid:
                if resolver is not None:
                    recorded_at_norm = recorded_at.replace("Z", "+00:00") if recorded_at else None
                    when = datetime.datetime.fromisoformat(recorded_at_norm) if recorded_at_norm else None
                    resolved = resolver.resolve(source_uuid, when)
                    transformed_observation["source"] = resolved.external_source_id
                    if resolved.source_name:
                        transformed_observation["source_name"] = resolved.source_name
                    if resolved.subject_type:
                        transformed_observation["subject_type"] = resolved.subject_type
                else:
                    transformed_observation["source"] = f"er-src-{source_uuid}"
            if location := observation.get("location"):
                transformed_observation["location"] = {
                    "lon": location.get("longitude"),
                    "lat": location.get("latitude"),
                }
            # Everything not already mapped goes to additional; preserve the raw
            # ER source UUID for traceability/reconciliation after the identity change.
            additional = {
                key: value for key, value in observation.items()
                if key not in transformed_observation.keys() and key not in ("source", "er_source_id")
            }
            if source_uuid:
                additional["er_source_id"] = source_uuid
            transformed_observation["additional"] = additional
        except Exception as e:
            logger.error(
                f"Error transforming observation {observation}: {e}",
                extra={"attention_needed": True},
            )
            continue
        else:
            transformed_data.append(transformed_observation)
    return transformed_data


# ---------------------------------------------------------------------------
# Reference actions: config-time lookups the Gundi portal calls while an
# operator is filling out a form (e.g. populating an "Event Type" dropdown).
# Stateless — they read only the integration's auth config. Errors from the
# load-bearing fetches (event types, schemas) propagate rather than being
# swallowed; the one exception is list_event_types' category-display lookup,
# which is best-effort enrichment for grouping and degrades to ungrouped
# options on failure (see
# docs/superpowers/specs/2026-07-31-reference-data-config-ui-design.md).
# ---------------------------------------------------------------------------

def _build_er_client(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> AsyncERClient:
    """The one AsyncERClient construction for every action. `auth_config`
    defaults to the integration's stored auth configuration; action_auth
    passes the one it is asked to validate. Raises IntegrationConfigurationError
    (URL kept out) when the site URL has no hostname."""
    if auth_config is None:
        auth_config = get_authentication_config(integration=integration)
    site_root = er_site_root(integration.base_url)
    client = AsyncERClient(
        service_root=f"{site_root}/api/v1.0",
        username=auth_config.username or None,
        password=auth_config.password.get_secret_value() if auth_config.password else None,
        token=auth_config.token.get_secret_value() if auth_config.token else None,
        token_url=f"{site_root}/oauth2/token",
        client_id="das_web_client",
        connect_timeout=DEFAULT_CONNECT_TIMEOUT_SECONDS,
    )
    # erclient's auth_headers() tries refresh_token() first and falls back to
    # login() only when the refresh returns False, but _token_request raises
    # on the token endpoint's 400 instead. A stale refresh token mid-run (a
    # backfill outlasting the access token) would then surface as a rejected
    # login with a perfectly good stored password. Turn that one case into
    # the False erclient expects, so the fallback login runs; a genuinely
    # wrong password still fails there and is reported as rejected.
    original_refresh = client.refresh_token

    async def refresh_or_fall_back_to_login(*args, **kwargs):
        try:
            return await original_refresh(*args, **kwargs)
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 400:
                return False
            raise

    client.refresh_token = refresh_or_fall_back_to_login
    return client


def _is_token_endpoint_url(url) -> bool:
    return "/oauth2/token" in str(url)


def _status_of(exc: Exception):
    """The HTTP status an exception carries, if any: erclient sets
    `status_code`; raw httpx status errors carry `response.status_code`."""
    status = getattr(exc, "status_code", None)
    if not isinstance(status, int):
        status = getattr(getattr(exc, "response", None), "status_code", None)
    return status if isinstance(status, int) and not isinstance(status, bool) else None


def _is_rejected_login(exc) -> bool:
    """The login itself was rejected, as opposed to an API call failing: the
    token endpoint answers 400 invalid_grant (or 401/403) to a wrong username
    or password. Through erclient's _call it arrives as ERClientBadRequest whose
    message (args[0], not str(), which appends ER's response body) names the
    token URL; from a bare login()/auth_headers() it is the raw httpx error for
    that URL. A 5xx or 429 from the token endpoint is not a rejection."""
    if isinstance(exc, httpx.HTTPStatusError):
        # Not 403: the token endpoint never answers 403 for a credential
        # rejection, so a 403 there is a proxy or WAF verdict ("denied access").
        return _is_token_endpoint_url(exc.request.url) and exc.response.status_code in (400, 401)
    return (
        isinstance(exc, ERClientBadRequest)
        and bool(exc.args) and _is_token_endpoint_url(exc.args[0])
    )


# Exceptions an EarthRanger call can raise. erclient's own hierarchy; raw
# httpx errors from login()/auth_headers(), which run outside its _call
# wrapper; and the ValueError/KeyError erclient itself raises on realistic
# failures (HTTPStatus(...).phrase on a CDN's 520, response.json() on a 200
# HTML page, auth["expires_in"] missing from a token body).
_ER_CALL_FAILURES = (ERClientException, httpx.HTTPError, ValueError, KeyError)


def _as_integration_error(exc: Exception, *, not_found_is_configuration: bool = True) -> IntegrationError:
    """Translate an EarthRanger call failure into the runner's classified errors.

    erclient's exceptions are not IntegrationError subclasses and carry no
    `.response`, so the runner cannot classify them: on the ephemeral path
    the portal wizard saw `500 {"error": "ERClientBadCredentials"}` and could
    not tell bad credentials from a broken site. One table keyed by the HTTP
    status serves every shape (erclient, raw httpx, erclient's own
    ValueError/KeyError), so the same ER verdict reads the same whichever
    path it took. The messages are fixed text on purpose: str(exc) carries
    ER's response body, or our request (for the login, the password), which
    must reach neither the activity log nor the portal.

    A 404 reads as a configuration error by default (the reference actions'
    case: a site without the v2 event-type API); the pull actions pass
    not_found_is_configuration=False, where a 404 means a stale resource such
    as a deleted subject group and the operator needs the status.
    """
    # A rejected login is reported as 401 whatever the token endpoint said (it
    # says 400 invalid_grant): the portal treats 401/403 as a credential
    # rejection and shows the operator that, which is the point.
    if _is_rejected_login(exc):
        return IntegrationAuthError("EarthRanger rejected the credentials", status_code=401)
    status = _status_of(exc)
    if isinstance(exc, httpx.TransportError) or (type(exc) is ERClientException and status is None):
        # httpx never escapes _call, so post-login network failures arrive as
        # erclient's status-less plain ERClientException (its network branch is
        # the only status-less raise a reference action can reach).
        return IntegrationConnectionError("EarthRanger could not be reached")
    if status is None:
        return IntegrationBadResponseError("EarthRanger returned an unexpected response")
    if status == 401:
        return IntegrationAuthError("EarthRanger rejected the credentials", status_code=status)
    if status == 403:
        return IntegrationAuthError("EarthRanger denied access with these credentials", status_code=status)
    if status == 404 and not_found_is_configuration:
        # An ER without the API this action needs (no v2 event-type API, or a
        # proxy routing only v1). A configuration problem, reported as such:
        # forwarding the 404 would collide with the runner's own 404 for
        # "action or configuration not found".
        return IntegrationConfigurationError(
            "EarthRanger does not expose the API this action needs; check the site URL and EarthRanger version."
        )
    if status in (429, 409):  # erclient maps 409 (one observation per second per source) to its rate-limit class too
        return IntegrationRateLimitError("EarthRanger rate-limited the request", status_code=status)
    if status in (502, 503, 504):
        return IntegrationConnectionError("EarthRanger could not be reached", status_code=status)
    if 300 <= status < 400:
        # erclient's httpx client does not follow redirects, so an http:// site
        # URL surfaces as the 3xx to https. A configuration problem, not a
        # provider verdict; the wizard cannot classify a 3xx status either.
        return IntegrationConfigurationError("Site URL redirects elsewhere; use the site's https URL.")
    return IntegrationBadResponseError("EarthRanger returned an unexpected response", status_code=status)


@asynccontextmanager
async def _translating_er_client(
        integration: Integration, auth_config: Optional[AuthenticateConfig] = None, *, only_er_requests: bool = False,
):
    """`_build_er_client`, entered, with EarthRanger call failures raised in
    the body coming out as IntegrationErrors (_as_integration_error).

    The client is built outside the translation: parsing the stored auth
    config can raise a pydantic ValidationError (a ValueError), which the
    runner renders itself and which is not an EarthRanger verdict.

    The reference actions and show_permissions only talk to EarthRanger in
    the body, so everything an ER call can raise is translated. The pull
    actions (only_er_requests=True) also talk to Gundi's Sensors API and run
    connector code in the body: there, only erclient's own exceptions and
    httpx errors whose request went to the ER site are translated. Everything
    else, a Gundi 401 or a connector bug, reaches the runner untouched, with
    its request details and traceback, so the activity feed keeps saying
    which side failed. The translated case still matters on that path: a
    transport failure on the token POST escapes erclient raw with `.request`
    intact, and the runner publishes `request.content`, which is the
    form-encoded username and password."""
    client = _build_er_client(integration, auth_config=auth_config)
    site = httpx.URL(er_site_root(integration.base_url))  # normalises the host the way request URLs are
    try:
        async with client as er_client:
            yield er_client
    except _ER_CALL_FAILURES as e:
        if only_er_requests and not _is_earthranger_failure(e, site):
            raise  # Gundi, or a connector bug: not ours to relabel, and it keeps its traceback
        translated = _as_integration_error(e, not_found_is_configuration=not only_er_requests)
        # No chained cause: on a saved integration the runner publishes the
        # formatted traceback, whose chained-cause section would render str(e)
        # (ER's response body, or our login request) into the activity feed.
        # The local log keeps the full original instead, since for a
        # status-less failure nothing else records which call failed or why.
        logger.warning(
            f"EarthRanger call failed: {_failure_summary(e)} -> {type(translated).__name__}", exc_info=e,
        )
        raise translated from None


def _is_earthranger_failure(exc: Exception, site: httpx.URL) -> bool:
    """Whether an exception raised inside a pull action's body came from the
    EarthRanger call rather than from Gundi or from connector code: erclient's
    own exceptions always did; an httpx error did if its request went to the
    ER site (compared by origin, host normalised as httpx does, so an IDN site
    URL matches its punycode request URL and a look-alike host does not); a
    ValueError/KeyError did if erclient raised it (HTTPStatus(...).phrase on a
    CDN's 520, response.json() on an HTML page, a token body without
    expires_in)."""
    if isinstance(exc, ERClientException):
        return True
    if isinstance(exc, httpx.HTTPError):
        try:
            url = exc.request.url
        except RuntimeError:  # httpx: no request attached
            return False
        return (url.scheme, url.host) == (site.scheme, site.host)
    tb = exc.__traceback__
    while tb is not None:
        if "/erclient/" in tb.tb_frame.f_code.co_filename.replace("\\", "/"):
            return True
        tb = tb.tb_next
    return False


async def action_list_event_types(integration: Integration, action_config: ListEventTypesQuery):
    """Reference action: v2 ER event types visible to this integration's credentials.

    Reuses `_fetch_event_type_maps`'s v1+v2 merge but offers only the v2-
    sourced slugs: ER's v2 pre-rendered schema endpoint 404s for classic v1
    event types, which would dead-end the list_event_type_fields /
    list_event_field_values cascade for them, so they're excluded here
    rather than offered and then failing one step later. Options are
    grouped by ER event category (falling back to no group when the
    category has no known display name), sorted by group then label.
    """
    async with _translating_er_client(integration) as earth_ranger:
        maps = await _fetch_event_type_maps(earth_ranger, strict_v2=True, all_categories=True)


    options = [
        ReferenceOption(
            value=slug,
            label=maps.display_by_slug.get(slug, slug),
            group=maps.category_display_by_slug.get(maps.category_slug_by_type_slug.get(slug)),
        )
        for slug in maps.v2_slugs
    ]
    options.sort(key=lambda o: (o.group or "", o.label or o.value))
    return ReferenceDataResponse(options=options, truncated=False).dict()


async def _fetch_event_type_fields(er_client, base_url: str, event_type: str):
    """Fetch + parse an ER event type's pre-rendered schema into ERFields.

    A 404 from ER (unknown event type, or a classic v1 event type — the v2
    schema endpoint 404s for those too) is translated to an
    IntegrationConfigurationError so it reads as a config-form error and the
    portal wizard sees it on the ephemeral path; any other upstream failure
    (e.g. a 5xx) propagates unchanged and is classified by its status.
    """
    try:
        raw_schema = await fetch_prerendered_event_schema(er_client, base_url, event_type)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404 and not _is_token_endpoint_url(e.request.url):
            logger.info(f"EarthRanger has no v2 schema for event type '{event_type}'.")
            # from None: the published traceback would otherwise render the
            # chained 404 with the ER host and the slug the message omits.
            raise IntegrationConfigurationError(
                "Event type not found in EarthRanger, or it is a classic v1 event type "
                "(reference actions support v2 event types only)."
            ) from None
        raise
    return parse_er_event_schema(raw_schema)


async def action_list_event_categories(integration: Integration, action_config: ListEventCategoriesQuery):
    """Reference action: ER event categories visible to this integration's credentials.

    Unlike the categories backfill in `_fetch_event_type_maps` (best-effort
    enrichment for pull filters and list_event_types' grouping), this fetch is load-bearing — errors
    propagate so the portal shows its "couldn't load options" degrade
    instead of silently offering an empty list.
    """
    async with _translating_er_client(integration) as earth_ranger:
        categories = await earth_ranger.get_event_categories()

    options = [
        ReferenceOption(value=cat["value"], label=cat.get("display") or cat["value"])
        for cat in _as_list(categories)
        if isinstance(cat, dict) and cat.get("value")
    ]
    options.sort(key=lambda o: o.label or o.value)
    return ReferenceDataResponse(options=options, truncated=False).dict()


def _category_slug(event_type: dict) -> Optional[str]:
    """An event type's category slug: v2 gives the slug, v1 a nested record."""
    category = event_type.get("category")
    return category.get("value") if isinstance(category, dict) else category


@action_title("Create Event Type")
@activity_logger()
async def action_create_event_type(integration: Integration, action_config: CreateEventTypeConfig):
    """Add an event type to the site unless it has one with that value already.

    Run from the portal, or by another integration that sends events to this
    site and needs the event type they arrive as (through Gundi's action
    execute endpoint, with the definition as config overrides). An existing
    event type is never changed: the result reports it as found, with its
    category, its geometry and whether it is active, so the caller can tell
    whether it fits.
    """
    value = action_config.value
    async with _translating_er_client(integration) as earth_ranger:
        try:
            # Asked for directly: without include_inactive EarthRanger answers
            # 404 for an inactive type, and the client's get_event_type can't
            # pass it. An inactive type still blocks a second one with its value.
            existing = await earth_ranger._get(
                f"activity/eventtypes/{value}",
                base_url=earth_ranger._api_root(VERSION_2_0),
                params={"include_inactive": True},
            )
        except ERClientNotFound:
            existing = None
        if not existing:
            # The v2 API can't address a classic (v1) event type, and EarthRanger
            # refuses a second type with the same value.
            classic = _as_list(await earth_ranger.get_event_types(include_inactive=True))
            existing = next(
                (et for et in classic if isinstance(et, dict) and et.get("value") == value), None
            )
        if existing:
            return {
                "status": "already_exists",
                "event_type": value,
                "category": _category_slug(existing),
                "geometry_type": existing.get("geometry_type"),
                # An inactive type is still found; the caller should know that it
                # is not usable as it is. None when EarthRanger does not say.
                "is_active": existing.get("is_active"),
            }
        categories = [
            cat["value"] for cat in _as_list(await earth_ranger.get_event_categories())
            if isinstance(cat, dict) and cat.get("value")
        ]
        if action_config.category not in categories:
            raise IntegrationConfigurationError(
                f"This site has no event category '{action_config.category}'. "
                f"Its categories are: {', '.join(sorted(categories))}."
            )
        event_type = {
            "value": value,
            "display": action_config.display,
            "category": action_config.category,
            "geometry_type": action_config.geometry_type.value,
            "default_priority": action_config.default_priority,
            "default_state": "active",
            "is_active": True,
            # The v2 API takes the form as a JSON document in a string.
            "schema": json.dumps(action_config.form_schema, indent=4),
        }
        if action_config.icon:
            # The v2 API reads a type's icon from "icon"; "icon_id" is what it shows back.
            event_type["icon"] = action_config.icon
        await earth_ranger.post_event_type(event_type, version=VERSION_2_0)
    return {
        "status": "created",
        "event_type": value,
        "category": action_config.category,
        "geometry_type": action_config.geometry_type.value,
        # As asked for: EarthRanger's answer to the create holds only a link to the type.
        "is_active": True,
    }



@action_title("Update Event Type")
@activity_logger()
async def action_update_event_type(integration: Integration, action_config: UpdateEventTypeConfig):
    """Replace the display name and the form of an event type the site already has.

    Run from the portal, or by another integration whose definition of the event
    type it sends here has changed (through Gundi's action execute endpoint, with
    the definition as config overrides). Whatever was edited in the form on the
    site is replaced. The category, the geometry, the icon, the default priority
    and whether the type is active are left as they are. Nothing is created: a
    site without the event type is reported as such.
    """
    value = action_config.value
    async with _translating_er_client(integration) as earth_ranger:
        try:
            # With include_inactive, as in create_event_type: an inactive type is
            # still the type to update.
            existing = await earth_ranger._get(
                f"activity/eventtypes/{value}",
                base_url=earth_ranger._api_root(VERSION_2_0),
                params={"include_inactive": True},
            )
        except ERClientNotFound:
            existing = None
        if not existing:
            classic = _as_list(await earth_ranger.get_event_types(include_inactive=True))
            found = next((et for et in classic if isinstance(et, dict) and et.get("value") == value), None)
            if found:
                # The v2 API can't address a classic (v1) event type, and its form
                # is in another format.
                return {
                    "status": "classic_event_type",
                    "event_type": value,
                    "category": _category_slug(found),
                    "geometry_type": found.get("geometry_type"),
                    "is_active": found.get("is_active"),
                }
            return {"status": "not_found", "event_type": value}
        await earth_ranger.patch_event_type(
            {
                "value": value,
                "display": action_config.display,
                # The v2 API takes the form as a JSON document in a string.
                "schema": json.dumps(action_config.form_schema, indent=4),
            },
            version=VERSION_2_0,
        )
    return {
        "status": "updated",
        "event_type": value,
        "category": _category_slug(existing),
        "geometry_type": existing.get("geometry_type"),
        "is_active": existing.get("is_active"),
    }


def _form_of(event_type: dict) -> Optional[dict]:
    """A v2 event type's form as an object: EarthRanger gives it as a JSON document in a string, or
    already parsed. None when it is neither."""
    form = event_type.get("schema")
    if isinstance(form, str):
        try:
            form = json.loads(form)
        except ValueError:
            return None
    return form if isinstance(form, dict) else None


@action_title("Show Event Type")
@activity_logger()
async def action_show_event_type(integration: Integration, action_config: ShowEventTypeConfig):
    """Read one event type from the site, with its form.

    Run from the portal, or by another integration that is about to run
    update_event_type and wants to keep what was edited on the site (through
    Gundi's action execute endpoint, with the value as config overrides).
    Nothing is changed.
    """
    value = action_config.value
    async with _translating_er_client(integration) as earth_ranger:
        try:
            # With include_inactive, as in create_event_type: an inactive type is
            # still there, and still blocks a second one with its value.
            existing = await earth_ranger._get(
                f"activity/eventtypes/{value}",
                base_url=earth_ranger._api_root(VERSION_2_0),
                params={"include_inactive": True, "include_schema": True},
            )
        except ERClientNotFound:
            existing = None
        if not existing:
            classic = _as_list(await earth_ranger.get_event_types(include_inactive=True))
            found = next((et for et in classic if isinstance(et, dict) and et.get("value") == value), None)
            if found:
                # A classic (v1) type's form is in another format, which
                # update_event_type cannot take back; it is left out.
                return {
                    "status": "classic_event_type",
                    "event_type": value,
                    "display": found.get("display"),
                    "category": _category_slug(found),
                    "geometry_type": found.get("geometry_type"),
                    "is_active": found.get("is_active"),
                }
            return {"status": "not_found", "event_type": value}
    return {
        "status": "found",
        "event_type": value,
        "display": existing.get("display"),
        "category": _category_slug(existing),
        "geometry_type": existing.get("geometry_type"),
        "is_active": existing.get("is_active"),
        # None when EarthRanger's answer holds no readable form.
        "form_schema": _form_of(existing),
    }


@action_title("Create Event Category")
@activity_logger()
async def action_create_event_category(integration: Integration, action_config: CreateEventCategoryConfig):
    """Add an event category to the site unless it has one with that value already.

    Run from the portal, or by another integration whose event types go in a
    category of their own, before it runs create_event_type (through Gundi's
    action execute endpoint). An existing category is never changed: the
    result reports it as found, with its display name and whether it is active.
    """
    value = action_config.value
    async with _translating_er_client(integration) as earth_ranger:
        # Inactive ones too: EarthRanger refuses a second category with the value.
        categories = _as_list(await earth_ranger.get_event_categories(include_inactive=True))
        existing = next((cat for cat in categories if isinstance(cat, dict) and cat.get("value") == value), None)
        if existing:
            return {
                "status": "already_exists",
                "category": value,
                "display": existing.get("display"),
                "is_active": existing.get("is_active"),
            }
        await earth_ranger.post_event_category(
            {"value": value, "display": action_config.display, "is_active": True}
        )
    return {"status": "created", "category": value, "display": action_config.display, "is_active": True}


# The model EarthRanger files an event form's choice lists under.
_CHOICE_MODEL = "activity.event"
_CHOICE_PAGE_SIZE = 200
# A list longer than this is not read to its end: the action stops instead of
# adding options it could not check for.
_CHOICE_PAGES_AT_MOST = 50
# EarthRanger's verdict on one option, as opposed to a problem with the site or
# with this integration's access, which the next option would meet as well.
_OPTION_REFUSAL_STATUSES = frozenset({400, 413, 422})
# After this many refusals running it is the list EarthRanger will not have,
# not one option: the rest are not sent.
_OPTION_REFUSALS_BEFORE_GIVING_UP = 3
# How much of EarthRanger's answer to a refused option is passed on: enough
# for a validation message, not a whole error page.
_OPTION_REFUSAL_TEXT_LIMIT = 500


async def _choices_of(earth_ranger, field: str) -> list:
    """Every option of one choice list, inactive ones included."""
    choices = []
    for page in range(1, _CHOICE_PAGES_AT_MOST + 1):
        try:
            answer = await earth_ranger._get(
                "choices",
                params={"model": _CHOICE_MODEL, "field": field, "page": page, "page_size": _CHOICE_PAGE_SIZE},
            )
        except ERClientBadRequest as exc:
            # EarthRanger checks the list's name against the names it holds, and
            # answers 400 for one it has never seen: a list with no options yet.
            if page == 1 and "is not one of the available choices" in (exc.response_body or ""):
                return []
            raise
        if not isinstance(answer, dict):
            return choices + _as_list(answer)
        choices.extend(answer.get("results") or [])
        if not answer.get("next"):
            return choices
    raise IntegrationBadResponseError(
        f"The choice list '{field}' has more than {_CHOICE_PAGES_AT_MOST * _CHOICE_PAGE_SIZE} options; "
        "nothing was added."
    )


@action_title("Add Choice Options")
@activity_logger()
async def action_add_choice_options(integration: Integration, action_config: AddChoiceOptionsConfig):
    """Add the options an event form's choice list is missing.

    Run from the portal, or by another integration for each choice-list field
    of an event type it creates (through Gundi's action execute endpoint). An
    option the site already has is left as it is, whether active or not, and
    none is removed: `stale` names the site's active options that were not
    asked for, which may be the site's own.

    An option EarthRanger refuses does not fail the action. It is reported in
    `refused` with EarthRanger's reason, and the rest are still added, so the
    caller can say which options are missing and why.
    """
    field = action_config.field
    wanted = action_config.options
    async with _translating_er_client(integration) as earth_ranger:
        existing = [choice for choice in await _choices_of(earth_ranger, field) if isinstance(choice, dict)]
        held = {choice.get("value") for choice in existing}
        asked_for = {option.value for option in wanted}
        missing = [option for option in wanted if option.value not in held]
        result = {
            "status": "ok",
            "field": field,
            "dry_run": action_config.dry_run,
            "added": [],
            "already_present": len(wanted) - len(missing),
            "stale": [
                choice["value"] for choice in existing
                if choice.get("value") and choice.get("is_active", True) and choice["value"] not in asked_for
            ],
            "refused": [],
            "not_attempted": 0,
        }
        if action_config.dry_run:
            result["added"] = [option.value for option in missing]
            return result
        refused_in_a_row = 0
        for position, option in enumerate(missing):
            payload = {
                "model": _CHOICE_MODEL, "field": field, "value": option.value, "display": option.display,
                "is_active": True,
            }
            if option.ordernum is not None:
                payload["ordernum"] = option.ordernum
            try:
                await earth_ranger._post("choices", payload=payload)
            except ERClientException as exc:
                status = getattr(exc, "status_code", None)
                if status == 409:
                    # Added by someone else since the list was read.
                    result["already_present"] += 1
                    refused_in_a_row = 0
                    continue
                if status not in _OPTION_REFUSAL_STATUSES:
                    raise
                result["status"] = "refused"
                result["refused"].append({
                    "value": option.value,
                    "status_code": status,
                    # The option is the caller's own, and the answer is about it;
                    # masked all the same, as it goes to the activity log.
                    "error": redact_body(exc.response_body or "")[:_OPTION_REFUSAL_TEXT_LIMIT],
                })
                refused_in_a_row += 1
                if refused_in_a_row == _OPTION_REFUSALS_BEFORE_GIVING_UP:
                    result["not_attempted"] = len(missing) - position - 1
                    break
                continue
            refused_in_a_row = 0
            result["added"].append(option.value)
    return result


async def action_list_subject_groups(integration: Integration, action_config: ListSubjectGroupsQuery):
    """Reference action: ER subject groups visible to this integration's credentials.

    Feeds the Subject Groups dropdown of pull_observations: the user picks a
    group by name and the group's UUID is stored. Reads the same subject group
    tree pull_observations resolves the picked groups in, so every group it
    can match is offered. A subgroup is grouped under its parent's path
    ("Parent / Child"), since sibling groups can share a name, the way
    list_event_types groups types by category. Like list_event_types, it
    offers names only: ER has no lighter call for the group names, and the
    portal keeps the answer for cache_ttl_seconds. The fetch is load-bearing:
    errors propagate so the portal says why the list is empty.
    """
    reader = ListReader()
    async with _translating_er_client(integration) as earth_ranger:
        tree = reader.records(await earth_ranger.get_subjectgroups(flat=False))

    options = []

    def walk(groups, path):
        for group in _as_list(groups):
            if not isinstance(group, dict) or not group.get("id"):
                continue
            name = group.get("name") or str(group["id"])
            options.append(ReferenceOption(
                value=str(group["id"]),
                label=name,
                group=" / ".join(path) or None,
            ))
            walk(group.get("subgroups") or [], path + [name])

    walk(tree, [])
    options.sort(key=lambda o: ((o.group or "").lower(), (o.label or "").lower()))
    # A paginated answer with more pages means the list is cut short.
    return ReferenceDataResponse(options=options, truncated=reader.incomplete).dict()


@action_title("Preview Events")
async def action_preview_events_share(integration: Integration, action_config: PreviewEventsShareQuery):
    """What the events form would send with its unsaved values, for the
    portal's confirmation on Save (gundi:share_preview): Pull Events' filters
    as pull_events applies them, or Share Events' selection as sync_events
    shares it. Failures propagate, so the portal can say why the preview is missing."""
    if not action_config.from_pull_form:
        from app.ersharing.preview import preview_events as preview_shared_events
        async with await _source_site(integration) as site:
            return await preview_shared_events(site, action_config.event_types, action_config.area_feature_groups)
    async with _translating_er_client(integration) as earth_ranger:
        return await preview_events(
            earth_ranger, er_site_root(integration.base_url),
            action_config.event_types, action_config.event_categories,
        )


@action_title("Preview Subjects")
async def action_preview_subjects_share(integration: Integration, action_config: PreviewSubjectsShareQuery):
    """What the subjects form would send with its unsaved values: Pull
    Observations' subject groups (a subject without a device sends nothing), or
    Share Subjects' selection as sync_observations shares it."""
    if not action_config.from_pull_form:
        from app.ersharing.preview import preview_subjects as preview_shared_subjects
        async with await _source_site(integration) as site:
            return await preview_shared_subjects(site, action_config.subject_groups,
                                                 action_config.area_feature_groups,
                                                 is_shared=await _subject_shared_check(integration))
    async with _translating_er_client(integration) as earth_ranger:
        return await preview_subjects(
            earth_ranger, er_site_root(integration.base_url), action_config.subject_group_ids,
            # The pull's own device lookup: a subject without a device sends nothing.
            source_assignments=functools.partial(_preview_source_assignments, earth_ranger),
        )


# subjectsources chunks the share preview reads at once, so a large group
# answers within the portal's preview timeout.
PREVIEW_ASSIGNMENT_CONCURRENCY = 8


async def _preview_source_assignments(er_client, subject_ids):
    """The pull's device lookup, a few chunks at a time, and whether it read
    every assignment."""
    report = {}
    found = await _fetch_source_assignments(
        er_client, subject_ids, concurrency=PREVIEW_ASSIGNMENT_CONCURRENCY, report=report)
    return found, not report.get("incomplete")


async def action_list_subject_types(integration: Integration, action_config: ListSubjectTypesQuery):
    """Reference action: subject subtypes observed on this ER site.

    Lists the distinct ``subject_subtype`` values of the site's subjects
    (including inactive ones — their subtypes remain valid mapping
    vocabulary), grouped by ``subject_type``. Each observed subject_type is
    itself offered as the first option of its group, marked as a fallback:
    destination-side subject mappings match subject_subtype first, then
    subject_type. On a value collision (a subtype slug equal to a type slug)
    the subtype wins. The subjectgroups fetch is load-bearing — errors
    propagate so the portal shows its "couldn't load options" degrade
    instead of silently offering an empty list.
    """
    async with _translating_er_client(integration) as earth_ranger:
        groups = await earth_ranger.get_subjectgroups(include_inactive=True, flat=True)

    type_by_subtype: Dict[str, str] = {}
    observed_types = set()
    for group in _as_list(groups):
        if not isinstance(group, dict):
            continue
        for subject in group.get("subjects", []) or []:
            if not isinstance(subject, dict):
                continue
            subject_type = subject.get("subject_type")
            if subject_type:
                observed_types.add(subject_type)
            subtype = subject.get("subject_subtype")
            if subtype:
                type_by_subtype.setdefault(subtype, subject_type)

    options = [
        ReferenceOption(value=subtype, group=subject_type)
        for subtype, subject_type in type_by_subtype.items()
    ]
    options.extend(
        ReferenceOption(
            value=subject_type,
            group=subject_type,
            description=f"Any '{subject_type}' subtype (fallback match)",
        )
        for subject_type in observed_types
        if subject_type not in type_by_subtype  # subtype wins the value
    )
    # Fallback-type options (the only ones carrying a description) sort
    # first within their group; subtypes follow alphabetically.
    options.sort(key=lambda o: (o.group or "", o.description is None, o.value))
    return ReferenceDataResponse(options=options, truncated=False).dict()


async def action_list_event_type_fields(integration: Integration, action_config: ListEventTypeFieldsQuery):
    """Reference action: field keys defined on one ER event type's schema."""
    async with _translating_er_client(integration) as earth_ranger:
        fields = await _fetch_event_type_fields(
            earth_ranger, integration.base_url, action_config.event_type
        )

    options = [
        ReferenceOption(
            value=f.key,
            label=f.title or f.key,
            description="choices" if f.is_enum else None,
        )
        for f in fields
    ]
    return ReferenceDataResponse(options=options).dict()


async def action_list_event_field_values(integration: Integration, action_config: ListEventFieldValuesQuery):
    """Reference action: allowed values for one choice field on an ER event type.

    Non-enum fields legitimately return an empty options list — they are
    free-text in ER, so there is nothing to suggest.
    """
    async with _translating_er_client(integration) as earth_ranger:
        fields = await _fetch_event_type_fields(
            earth_ranger, integration.base_url, action_config.event_type
        )

    field_match = next((f for f in fields if f.key == action_config.field_key), None)
    if field_match is None:
        logger.info(
            f"Field '{action_config.field_key}' not found on event type "
            f"'{action_config.event_type}' in EarthRanger."
        )
        raise IntegrationConfigurationError("Field not found on that event type in EarthRanger.")
    if not field_match.is_enum:
        return ReferenceDataResponse(options=[]).dict()
    options = [
        ReferenceOption(value=choice.value, label=choice.display)
        for choice in field_match.choices
    ]
    return ReferenceDataResponse(options=options).dict()


# Maps an ER event field name to the corresponding key the sensors-API
# EventCreateUpdateSerializer accepts on PATCH (see cdip PR #428). For each
# entry: (er_event_field, serializer_patch_field, state_record_key).
_ER_FIELD_DIFF_MAP = (
    ("state", "status", "state"),      # ER 'state' → cdip 'status'
    ("priority", "priority", "priority"),
    ("title", "title", "title"),
)


def _extract_object_id_from_post_events_response(response):
    """Pull the Gundi-assigned object_id out of a post_events response.

    post_events always wraps in a list on the wire — even for a single event —
    so the response is normally a list of dicts. Be defensive about dict
    responses too in case the API surface ever shifts.
    """
    if isinstance(response, list):
        if not response:
            return None
        first = response[0]
        if isinstance(first, dict):
            return first.get("object_id")
        return None
    if isinstance(response, dict):
        return response.get("object_id")
    return None


async def _save_event_state(integration_id, er_event_uuid, gundi_object_id, er_event,
                            seen_note_ids, seen_file_ids=None):
    """Persist per-event state under (pull_events, er_event_uuid)."""
    await state_manager.set_state(
        integration_id=integration_id,
        action_id="pull_events",
        source_id=er_event_uuid,
        state={
            "gundi_object_id": gundi_object_id,
            "updated_at": er_event.get("updated_at"),
            "state": er_event.get("state"),
            "priority": er_event.get("priority"),
            "title": er_event.get("title"),
            "seen_note_ids": list(seen_note_ids),
            "seen_file_ids": list(seen_file_ids or []),
        },
    )


async def _emit_event_updates(er_event, state_record, integration_id):
    """Emit one Gundi update_event per detected change on a previously-seen event.

    Returns a tuple (emitted_count, new_seen_note_ids). The caller persists
    the updated state after we return so a transient failure mid-loop leaves
    the watermark untouched and the next run can re-detect.
    """
    gundi_object_id = state_record["gundi_object_id"]
    seen_note_ids = list(state_record.get("seen_note_ids", []))
    seen_set = set(seen_note_ids)
    emitted = 0

    # New notes — one update_event each, preserves author + timestamp per comment.
    for note in er_event.get("notes") or []:
        note_id = note.get("id")
        if not note_id or note_id in seen_set:
            continue
        await update_event_in_gundi(
            gundi_object_id=gundi_object_id,
            changes={"notes": [note]},
            integration_id=integration_id,
        )
        seen_note_ids.append(note_id)
        seen_set.add(note_id)
        emitted += 1

    # Field changes — one update_event per changed field.
    for er_field, patch_field, state_key in _ER_FIELD_DIFF_MAP:
        new_value = er_event.get(er_field)
        if new_value == state_record.get(state_key):
            continue
        await update_event_in_gundi(
            gundi_object_id=gundi_object_id,
            changes={patch_field: new_value},
            integration_id=integration_id,
        )
        emitted += 1

    return emitted, seen_note_ids


# Guardrail: don't pull pathological uploads (videos, raw camera dumps) into
# runner memory / the attachments bucket. Oversized files are marked seen so
# they aren't re-downloaded on every run.
#
# Known limitation: erclient's get_file() is non-streaming (it reads the full
# response body into memory before we ever see response.content), so this cap
# is only enforced after the whole file is already in memory — it does not
# bound peak memory usage for oversized files. A pre-download size check
# (e.g. via a HEAD request or Content-Length) is a known follow-up.
MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024


async def _forward_event_files(er_client, er_event, gundi_object_id, integration_id, seen_file_ids):
    """Forward not-yet-seen ER event files to Gundi as event attachments.

    Unlike notes (marked seen-without-forwarding on first sight), files ARE
    forwarded the first time an event is seen — the attachment is part of the
    event itself, not conversation history.

    Returns (forwarded_count, updated_seen_file_ids). A per-file failure is
    logged and the file is left out of seen_file_ids, so it is retried the
    next time the event is updated in ER (or on a forced re-run) — NOT on the
    very next pull, since the watermark advances and the seen-event freshness
    check (unchanged `updated_at`) skips the event entirely until it changes
    again; one bad file never blocks the rest of the event (or the run).

    Note: get_file() is non-streaming, so the MAX_ATTACHMENT_BYTES cap below is
    only enforced after the full file body is already in memory (see the
    comment on MAX_ATTACHMENT_BYTES).
    """
    seen = list(seen_file_ids)
    seen_set = set(seen)
    forwarded = 0
    for entry in er_event.get("files") or []:
        file_id = entry.get("id")
        url = entry.get("url")
        if file_id and file_id in seen_set:
            continue
        if not file_id or not url:
            logger.warning(
                "Skipping malformed ER file entry on event %s; missing id or url. keys=%r",
                er_event.get("id"), sorted(entry.keys()),
            )
            continue
        filename = entry.get("filename") or f"attachment-{file_id}"
        try:
            response = await er_client.get_file(url)
            content = response.content
            if len(content) > MAX_ATTACHMENT_BYTES:
                logger.warning(
                    "Skipping oversized ER file %s (%d bytes) on event %s.",
                    file_id, len(content), er_event.get("id"),
                )
                seen.append(file_id)
                seen_set.add(file_id)
                continue
            await send_event_attachments_to_gundi(
                event_id=gundi_object_id,
                attachments=[(filename, content)],
                integration_id=integration_id,
            )
        except Exception:
            logger.exception(
                "Failed to forward ER file %s on event %s; it will be retried "
                "when the event is next updated in ER (or on a forced re-run).",
                file_id, er_event.get("id"),
            )
            continue
        seen.append(file_id)
        seen_set.add(file_id)
        forwarded += 1
    return forwarded, seen



# --- Share Events / Share Subjects (EarthRanger to EarthRanger) ---------------
# The work lives in app/ersharing. app/actions/__init__.py imports this module
# at import time, so app.ersharing is imported inside each handler; a top-level
# import would be circular. Share reads this integration's own `auth` config.


@action_title("ER2ER Event Sharing")
@crontab_schedule("*/5 * * * *")
@activity_logger()
async def action_sync_events(integration: Integration, action_config: SyncEventsConfig):
    from app.ersharing.sync_events import run_sync_events
    return await run_sync_events(integration, action_config)


@action_title("ER2ER Observation Sharing")
@crontab_schedule("*/5 * * * *")
@activity_logger()
async def action_sync_observations(integration: Integration, action_config: SyncObservationsConfig):
    from app.ersharing.sync_observations import run_sync_observations
    return await run_sync_observations(integration, action_config)


async def _subject_shared_check(integration):
    """A check for the subjects preview: has every EarthRanger destination on this
    connection already received the subject once (Share saved its progress)? None when
    the destinations can't be read, so the preview keeps its old-point notes."""
    from app.ersharing.destinations import EARTHRANGER_TYPE
    from app.ersharing.state import OBSERVATIONS_ACTION, ShareState
    from app.ersharing.sync_observations import subject_marker_key
    try:
        async with GundiClient() as gundi:
            connection = await gundi.get_connection_details(str(integration.id))
    except Exception:
        logger.warning("Preview Subjects: couldn't read the destinations from Gundi", exc_info=True)
        return None
    destination_ids = [str(d.id) for d in (connection.destinations or [])
                       if d.type and d.type.value == EARTHRANGER_TYPE]
    if not destination_ids:
        return None
    state = ShareState(str(integration.id))

    async def is_shared(subject_id: str) -> bool:
        for destination_id in destination_ids:
            if await state.get_marker(OBSERVATIONS_ACTION, subject_marker_key(destination_id, subject_id)) is None:
                return False
        return True
    return is_shared


async def _source_site(integration):
    from app.ersharing import clients
    auth = clients.auth_config_of(integration.configurations)
    return clients.open_site(clients.source_url_of(integration, auth), auth, role="source")


async def action_list_share_event_types(integration: Integration, action_config: ListShareEventTypesQuery):
    """Reference action for Share Events: the site's active event types, v2 and v1.

    list_event_types offers v2 types only (it feeds the event type field
    picker); Share copies v1 types too, so they belong in its picker. A v2 type
    wins on the same value."""
    async with await _source_site(integration) as site:
        event_types = await site.list_event_types_v2()
        known = {t["value"] for t in event_types}
        event_types += [t for t in await site.list_event_types_v1()
                        if t.get("is_active", True) and t.get("value") not in known]

    def group(event_type):
        category = event_type.get("category")
        return category.get("display") if isinstance(category, dict) else category

    options = [ReferenceOption(value=t["value"], label=t.get("display") or t["value"], group=group(t))
               for t in event_types]
    return ReferenceDataResponse(options=sorted(options, key=lambda o: (o.label or "").lower())).dict()


async def action_list_feature_groups(integration: Integration, action_config: ListFeatureGroupsQuery):
    """Reference action: the site's spatial feature groups, for the Share area filters."""
    async with await _source_site(integration) as site:
        feature_groups = await site.list_feature_groups()
    options = [ReferenceOption(value=str(f["id"]), label=f.get("name")) for f in feature_groups]
    return ReferenceDataResponse(options=sorted(options, key=lambda o: (o.label or "").lower())).dict()
