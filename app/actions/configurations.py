import json
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, SecretStr, validator

from app.services.utils import FieldWithUIOptions, GlobalUISchemaOptions, UIOptions
from .core import AuthActionConfiguration, GenericActionConfiguration, PullActionConfiguration, ExecutableActionMixin, ReferenceActionConfiguration


class ERAuthenticationType(str, Enum):
    TOKEN = "token"
    USERNAME_PASSWORD = "username_password"


# Display labels for the portal's Authentication Type dropdown. A bare JSON
# Schema enum carries no labels, so rjsf would render the raw values.
AUTH_TYPE_DISPLAY_NAMES = {
    ERAuthenticationType.TOKEN: "Token",
    ERAuthenticationType.USERNAME_PASSWORD: "Username & Password",
}


class EventFilterDateField(str, Enum):
    """Which ER timestamp on an Event the start/end window applies to.

    Maps to ER's three event filter keys:
      EVENT_TIME → date_range (Event.event_time)
      CREATED_AT → create_date (Event.created_at)
      UPDATED_AT → update_date (Event.updated_at)
    """
    EVENT_TIME = "event_time"
    CREATED_AT = "created_at"
    UPDATED_AT = "updated_at"


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    authentication_type: ERAuthenticationType = Field(
        ERAuthenticationType.TOKEN,
        description="Type of authentication to use."
    )
    username: Optional[str] = Field(
        "",
        example="myuser",
        description="Username used to authenticate against Earth Ranger API",
    )
    password: Optional[SecretStr] = Field(
        "",
        example="mypasswd1234abc",
        description="Password used to authenticate against Earth Ranger API",
        format="password"
    )
    token: Optional[SecretStr] = Field(
        "",
        example="1b4c1e9c-5ee0-44db-c7f1-177ede2f854a",
        description="Token used to authenticate against Earth Ranger API",
        format="password"
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["authentication_type", "token", "username", "password"],
    )

    class Config:
        @staticmethod
        def schema_extra(schema: dict):
            # Remove token, username, and password from the root properties
            schema["properties"].pop("token", None)
            schema["properties"].pop("username", None)
            schema["properties"].pop("password", None)

            # Replace the enum $ref with an inline oneOf of const/title pairs
            # so the portal shows display labels instead of raw enum values.
            # Generated metadata (description, default) is kept in place so it
            # can't drift from the Field definition; pydantic v1 emits no
            # property-level title for enum fields, so set it here. Stored
            # values are unchanged, so existing configs and the if/then/else
            # below keep working.
            auth_type = schema["properties"]["authentication_type"]
            auth_type.pop("allOf", None)
            auth_type.pop("$ref", None)
            auth_type.setdefault("title", "Authentication Type")
            auth_type["type"] = "string"
            auth_type["oneOf"] = [
                {
                    "const": member.value,
                    "title": AUTH_TYPE_DISPLAY_NAMES.get(
                        member, member.value.replace("_", " ").title()
                    ),
                }
                for member in ERAuthenticationType
            ]
            # Note: the ERAuthenticationType entry in "definitions" stays —
            # pydantic v1 attaches definitions after schema_extra runs — but
            # it's unreferenced now, so rjsf ignores it.

            # Show token OR username & password based on authentication_type
            schema.update({
                "if": {
                    "properties": {
                        "authentication_type": {"const": "token"}
                    }
                },
                "then": {
                    "required": ["token"],
                    "properties": {
                        "token": {
                            "title": "Token",
                            "description": "Token used to authenticate against Earth Ranger API",
                            "default": "",
                            "example": "1b4c1e9c-5ee0-44db-c7f1-177ede2f854a",
                            "format": "password",
                            "type": "string",
                            "writeOnly": True
                        }
                    }
                },
                "else": {
                    "required": ["username", "password"],
                    "properties": {
                        "username": {
                            "title": "Username",
                            "description": "Username used to authenticate against Earth Ranger API",
                            "default": "",
                            "example": "myuser",
                            "type": "string"
                        },
                        "password": {
                            "title": "Password",
                            "description": "Password used to authenticate against Earth Ranger API",
                            "default": "",
                            "example": "mypasswd1234abc",
                            "format": "password",
                            "type": "string",
                            "writeOnly": True
                        }
                    }
                }
            })


class ShowPermissionsConfig(GenericActionConfiguration, ExecutableActionMixin):
    include_subjects_from_subgroups_in_parent: bool = Field(
        True,
        title="Include Subjects from Subgroups in Parent Group",
        description="When showing subjects from a group, include subjects from its subgroups as well."
    )


class EventGeometryType(str, Enum):
    POINT = "Point"
    POLYGON = "Polygon"


# The form of an event type with no fields, as EarthRanger's v2 API takes it.
EMPTY_EVENT_FORM = {
    "json": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "properties": {},
        "required": [],
        "type": "object",
        "unevaluatedProperties": False,
    },
    "ui": {"fields": {}, "headers": {}, "order": [], "sections": {}},
}


class _EventTypeFormConfig(GenericActionConfiguration, ExecutableActionMixin):
    """What Create Event Type and Update Event Type share: the event type's value, its display name and its
    form, pasted as text in the portal."""

    value: str = Field(
        ...,
        title="Value",
        regex=r"^[a-z0-9_]+$",
        example="olmoearth_detection",
        description="The event type's identifier in EarthRanger: lowercase letters, digits and underscores.",
    )
    display: str = Field(
        ...,
        min_length=1,
        title="Display name",
        example="OlmoEarth Detection",
        description="The name EarthRanger shows for the event type.",
    )
    # Named form_schema because pydantic models already have a schema() method.
    form_schema: Dict[str, Any] = Field(
        default_factory=lambda: json.loads(json.dumps(EMPTY_EVENT_FORM)),
        title="Form",
        description='The event type\'s form as EarthRanger\'s v2 schema: a JSON object with "json" and "ui". Leave empty for an event type with no fields.',
    )

    class Config:
        @staticmethod
        def schema_extra(schema: dict):
            # The portal renders an object as nested inputs with nowhere to paste a
            # document, so the form is advertised as text and parsed below.
            schema["properties"]["form_schema"]["type"] = "string"

    @validator("form_schema", pre=True)
    def _form_from_text(cls, value):
        if value in (None, ""):
            return json.loads(json.dumps(EMPTY_EVENT_FORM))
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError as exc:
                raise ValueError("The form must be a JSON object") from exc
        return value

    @validator("form_schema")
    def _form_has_both_parts(cls, value):
        if not isinstance(value.get("json"), dict) or not isinstance(value.get("ui"), dict):
            raise ValueError('The form needs a "json" object and a "ui" object')
        return value

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        base = super().ui_schema(*args, **kwargs)
        base.setdefault("form_schema", {})["ui:widget"] = "textarea"
        return base


class CreateEventTypeConfig(_EventTypeFormConfig):
    """Adds an event type to the EarthRanger site, unless it already has one with
    that value. Other integrations that send events here run it to set up the
    event type their events arrive as."""

    category: str = Field(
        ...,
        min_length=1,
        title="Event category",
        description="The existing EarthRanger event category to create the event type in.",
    )
    geometry_type: EventGeometryType = Field(
        EventGeometryType.POINT,
        title="Geometry",
        description="Whether events of this type are located by a point or by a polygon.",
    )
    icon: Optional[str] = Field(
        None,
        title="Icon",
        example="generic_rep",
        description="The name of an EarthRanger event type icon. EarthRanger picks its default when empty.",
    )
    default_priority: int = Field(
        0,
        title="Default priority",
        description="0 (gray), 100 (green), 200 (amber) or 300 (red).",
    )
    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["value", "display", "category", "geometry_type", "icon", "default_priority", "form_schema"],
    )

    @validator("default_priority")
    def _known_priority(cls, value):
        if value not in (0, 100, 200, 300):
            raise ValueError("Priority must be 0, 100, 200 or 300")
        return value

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        base = super().ui_schema(*args, **kwargs)
        base.setdefault("category", {})["gundi:reference"] = _reference("list_event_categories")
        return base


class UpdateEventTypeConfig(_EventTypeFormConfig):
    """Replaces the display name and the form of an event type the EarthRanger site already has. Other
    integrations that send events here run it when the definition of their event type changes."""

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["value", "display", "form_schema"],
    )


class ShowEventTypeConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Reads one event type from the EarthRanger site, with its form. Other integrations run it before
    Update Event Type, to keep what was edited on the site."""

    value: str = Field(
        ...,
        title="Value",
        regex=r"^[a-z0-9_]+$",
        example="olmoearth_detection",
        description="The event type's identifier in EarthRanger: lowercase letters, digits and underscores.",
    )


class CreateEventCategoryConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Adds an event category to the EarthRanger site, unless it already has one with that value. Other
    integrations run it before Create Event Type when their event types go in a category of their own."""

    value: str = Field(
        ...,
        title="Value",
        regex=r"^[a-z0-9_]+$",
        example="olmoearth",
        description="The category's identifier in EarthRanger: lowercase letters, digits and underscores.",
    )
    display: str = Field(
        ...,
        min_length=1,
        max_length=100,
        title="Display name",
        example="OlmoEarth",
        description="The name EarthRanger shows for the category.",
    )
    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(order=["value", "display"])


class ChoiceOption(BaseModel):
    value: str = Field(..., min_length=1)
    display: str = Field(..., min_length=1)
    ordernum: Optional[int] = None


class AddChoiceOptionsConfig(GenericActionConfiguration, ExecutableActionMixin):
    """Adds the options an event form's choice list is missing. Options the site already has are left as
    they are, and none is removed. Other integrations run it for each choice-list field of an event type
    they create."""

    field: str = Field(
        ...,
        title="Choice list",
        regex=r"^[A-Za-z0-9_\-]+$",
        example="species",
        description="The name of the choice list in EarthRanger, as the event form's field refers to it.",
    )
    options: List[ChoiceOption] = Field(
        ...,
        title="Options",
        description='The options the list should offer, as a JSON list: [{"value": "lion", "display": "Lion"}]. '
                    'An optional "ordernum" sets an option\'s position.',
    )
    dry_run: bool = Field(
        False,
        title="Preview only",
        description="Report what would be added without changing the site.",
    )
    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(order=["field", "options", "dry_run"])

    class Config:
        @staticmethod
        def schema_extra(schema: dict):
            # Pasted as text, like an event type's form: the portal's editor for a
            # list of objects is one row of inputs per option.
            schema["properties"]["options"] = {
                key: schema["properties"]["options"][key] for key in ("title", "description")
            }
            schema["properties"]["options"]["type"] = "string"
            schema.get("definitions", {}).pop("ChoiceOption", None)

    @validator("options", pre=True)
    def _options_from_text(cls, value):
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError as exc:
                raise ValueError("The options must be a JSON list") from exc
        if not isinstance(value, list):
            raise ValueError("The options must be a JSON list")
        return value

    @validator("options")
    def _each_value_once(cls, value):
        if not value:
            raise ValueError("Give at least one option")
        values = [option.value for option in value]
        repeated = sorted({v for v in values if values.count(v) > 1})
        if repeated:
            raise ValueError(f"These option values are given more than once: {', '.join(repeated)}")
        return value

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        base = super().ui_schema(*args, **kwargs)
        base.setdefault("options", {})["ui:widget"] = "textarea"
        return base


class PullObservationsConfig(PullActionConfiguration):
    """Shares observations with other platforms through Gundi."""

    start_datetime: str = FieldWithUIOptions(
        ...,
        title="Start Datetime",
        description=(
            "ISO-8601 timestamp filtering observations by their recorded_at. "
            "Used only on the FIRST run, or whenever 'force_run_since_start' is true. "
            "After a successful run the action tracks its own watermark and ignores this value "
            "until the next manual reset."
        ),
        format="date-time",
        ui_options=UIOptions(widget="date-time"),
    )
    end_datetime: Optional[str] = FieldWithUIOptions(
        None,
        title="End Datetime",
        description=(
            "Optional ISO-8601 ceiling on recorded_at. Sent to ER on every run, even after the "
            "internal watermark has advanced — leave empty for ongoing pulls and only set it for "
            "bounded historical backfills. After a bounded backfill finishes, clear this field "
            "(otherwise every later run recomputes an empty window and logs an empty completion)."
        ),
        format="date-time",
        ui_options=UIOptions(widget="date-time"),
    )
    force_run_since_start: bool = FieldWithUIOptions(
        False,
        title="Force Run From Start Datetime",
        description=(
            "Resets the internal watermark for one run, so the next pull starts at "
            "'start_datetime' instead. Toggle off again after the catch-up run completes — "
            "otherwise every subsequent run will re-pull from start_datetime."
        ),
    )
    subject_group_ids: List[str] = Field(
        default_factory=list,
        title="Subject Groups",
        description=(
            "ER subject groups whose members' observations should be included. Pick a group "
            "from the list, or paste its UUID (the Show Permissions action lists every group's UUID). "
            "Picking a parent group includes its sub-groups' subjects (resolved recursively). "
            "An empty list applies no group constraint."
        ),
    )
    subwindow_days: int = FieldWithUIOptions(
        1,
        title="Sub-window Size (days)",
        description=(
            "Backfill granularity: the pull processes the [start, end] window in "
            "slices this many days wide, per source, committing progress after each "
            "slice. Smaller values bound memory and re-work on resume; larger values "
            "reduce per-slice overhead. Default 1."
        ),
        ge=1,
        ui_options=UIOptions(widget="updown"),
    )
    continue_immediately: bool = FieldWithUIOptions(
        False,
        title="Continue Immediately (self-re-trigger)",
        description=(
            "When a run hits its time budget with work remaining, immediately "
            "re-trigger the next chunk via PubSub instead of waiting for the next "
            "scheduled tick. Faster backfills, but requires INTEGRATION_COMMANDS_TOPIC "
            "to be configured. Off by default (scheduler-driven catch-up)."
        ),
    )
    # This integration is most often used only as a destination, so scheduled
    # pulling is OFF by default — the scheduler skips this action quietly until
    # an operator opts in. Enable it on integrations that should pull
    # observations from EarthRanger.
    run_on_schedule: bool = Field(
        False,
        title="Run On Schedule",
        description=(
            "When enabled, this action runs automatically on its configured schedule. "
            "Off by default — enable it for integrations that should pull observations from "
            "EarthRanger; leave it off when this integration is used only as a destination."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["start_datetime", "end_datetime", "subject_group_ids", "subwindow_days", "force_run_since_start", "continue_immediately", "run_on_schedule"],
    )

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        """Offer the site's subject groups by name (gundi:reference), and ask
        the portal to confirm, on Save, which subjects this pull will send
        (see _share_preview)."""
        base = super().ui_schema(*args, **kwargs)
        # Each list item is a dropdown of the site's subject groups by name;
        # the stored value stays the group UUID.
        base["subject_group_ids"] = {"items": {"gundi:reference": _reference("list_subject_groups")}}
        base["gundi:share_preview"] = _share_preview(
            "preview_subjects_share", "subjects", ["subject_group_ids"]
        )
        return base


class PullEventsConfig(PullActionConfiguration):
    """Shares events with other platforms through Gundi."""

    start_datetime: str = FieldWithUIOptions(
        ...,
        title="Start Datetime",
        description=(
            "ISO-8601 timestamp filtering events by the field selected in "
            "'filter_date_field' (default: updated_at). Used only on the FIRST run, or whenever "
            "'force_run_since_start' is true. After a successful run the action tracks its own "
            "watermark and ignores this value until the next manual reset."
        ),
        format="date-time",
        ui_options=UIOptions(widget="date-time"),
    )
    end_datetime: Optional[str] = FieldWithUIOptions(
        None,
        title="End Datetime",
        description=(
            "Optional ISO-8601 ceiling on the field selected in 'filter_date_field'. "
            "Sent to ER on every run, even after the internal watermark has advanced — leave "
            "empty for ongoing pulls and only set it for bounded historical backfills."
        ),
        format="date-time",
        ui_options=UIOptions(widget="date-time"),
    )
    filter_date_field: EventFilterDateField = FieldWithUIOptions(
        EventFilterDateField.UPDATED_AT,
        title="Filter By Date Field",
        description=(
            "Which ER timestamp the start/end window applies to. "
            "'updated_at' (the default) catches backdated events and late edits on subsequent "
            "runs because the watermark compares against when ER last touched the row. "
            "'created_at' is similar but ignores edits after the event first appears. "
            "'event_time' filters by when the event actually occurred and will silently miss "
            "events whose event_time predates the current watermark — use only for bounded "
            "historical backfills."
        ),
    )
    force_run_since_start: bool = FieldWithUIOptions(
        False,
        title="Force Run From Start Datetime",
        description=(
            "Resets the internal watermark for one run, so the next pull starts at "
            "'start_datetime' instead. Toggle off again after the catch-up run completes — "
            "otherwise every subsequent run will re-pull from start_datetime."
        ),
    )
    include_attachments: bool = FieldWithUIOptions(
        False,
        title="Forward Event Attachments",
        description=(
            "When enabled, files attached to ER events (photos, documents) are "
            "forwarded to Gundi as event attachments, so destinations that "
            "support them (e.g. EarthRanger, CMORE) receive the files. Files "
            "added to an event after it was first forwarded are picked up on "
            "subsequent runs. Off by default: enabling changes what existing "
            "downstream destinations receive."
        ),
    )
    event_types: List[str] = Field(
        default_factory=list,
        title="Event Types",
        description=(
            "ER event-type slugs to pull. Add one slug per item, e.g. wildlife_sighting_rep. "
            "Run the 'show_permissions' action to see the slugs available for this account. "
            "Combined with Event Categories using ER's AND semantics. "
            "Leave empty to apply no event-type constraint."
        ),
    )
    event_categories: List[str] = Field(
        default_factory=list,
        title="Event Categories",
        description=(
            "ER event-category slugs. Add one slug per item, e.g. wildlife. "
            "ER applies type and category filters with AND semantics. "
            "Leave empty to apply no category constraint."
        ),
    )
    # This integration is most often used only as a destination, so scheduled
    # pulling is OFF by default — the scheduler skips this action quietly until
    # an operator opts in. Enable it on integrations that should pull events
    # from EarthRanger.
    run_on_schedule: bool = Field(
        False,
        title="Run On Schedule",
        description=(
            "When enabled, this action runs automatically on its configured schedule. "
            "Off by default — enable it for integrations that should pull events from "
            "EarthRanger; leave it off when this integration is used only as a destination."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["start_datetime", "end_datetime", "filter_date_field", "event_types", "event_categories", "force_run_since_start", "include_attachments", "run_on_schedule"],
    )

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        """Annotate the slug-list fields with gundi:reference so the portal
        renders each list item as a live dropdown fed by this integration's
        own reference actions (target "self" — the form being configured IS
        the ER integration that can answer). Deliberately no ui:widget:
        portals without reference support keep plain text inputs. The
        annotation sits on the array's ``items`` node so rjsf applies it to
        every element. Spec:
        https://github.com/PADAS/gundi-integration-cmore/blob/main/docs/superpowers/specs/2026-07-31-reference-data-config-ui-design.md
        """
        base = super().ui_schema(*args, **kwargs)
        base["event_types"] = {"items": {"gundi:reference": _reference("list_event_types")}}
        base["event_categories"] = {"items": {"gundi:reference": _reference("list_event_categories")}}
        base["gundi:share_preview"] = _share_preview(
            "preview_events_share", "events", ["event_types", "event_categories"]
        )
        return base


def _reference(action: str, params: Optional[dict] = None) -> dict:
    """Build a gundi:reference ui_schema annotation (mirrors the helper in
    gundi-integration-cmore's configurations.py; ER only needs target "self")."""
    return {
        "action": action,
        "target": "self",
        "params": params or {},
        "allow_free_text": True,
    }


def _share_preview(action: str, kind: str, selection_fields: List[str]) -> dict:
    """gundi:share_preview ui_schema annotation: before saving the action, the
    portal shows what it will send, read from the preview action `action` with
    the section's unsaved values. `kind` is "events" or "subjects";
    `selection_fields` are the fields the user picks in (all empty means
    everything). Spec: gundi-portal
    docs/superpowers/specs/2026-11-09-er2er-sharing-preview-modal-design.md
    """
    return {"action": action, "kind": kind, "selection_fields": list(selection_fields)}


class PreviewEventsShareQuery(ReferenceActionConfiguration):
    """What the events form would send with these values, for Pull Events and
    Share Events alike. The portal sends the section's whole form: Pull Events'
    form carries `start_datetime` and the category filter, Share Events' form
    the area filter. The event type selection is read for both."""
    event_types: List[str] = Field(default_factory=list)
    event_categories: List[str] = Field(default_factory=list)
    area_feature_groups: List[str] = Field(default_factory=list)
    start_datetime: Optional[str] = None

    @property
    def from_pull_form(self) -> bool:
        return bool(self.__fields_set__ & {"start_datetime", "event_categories"})


class PreviewSubjectsShareQuery(ReferenceActionConfiguration):
    """What the subjects form would send with these values, for Pull
    Observations and Share Subjects alike. Pull Observations' form carries
    `start_datetime` and `subject_group_ids`; Share Subjects' form
    `subject_groups` and the area filter."""
    subject_group_ids: List[str] = Field(default_factory=list)
    subject_groups: List[str] = Field(default_factory=list)
    area_feature_groups: List[str] = Field(default_factory=list)
    start_datetime: Optional[str] = None

    @property
    def from_pull_form(self) -> bool:
        return bool(self.__fields_set__ & {"start_datetime", "subject_group_ids"})


class ListEventTypesQuery(ReferenceActionConfiguration):
    """List the ER event types visible to this integration's credentials."""


class ListEventCategoriesQuery(ReferenceActionConfiguration):
    """List the ER event categories visible to this integration's credentials."""


class ListSubjectGroupsQuery(ReferenceActionConfiguration):
    """List the ER subject groups visible to this integration's credentials."""


class ListSubjectTypesQuery(ReferenceActionConfiguration):
    """List the subject subtypes observed on this ER site (plus their parent
    subject types as fallback options)."""


class ListEventTypeFieldsQuery(ReferenceActionConfiguration):
    event_type: str


class ListEventFieldValuesQuery(ReferenceActionConfiguration):
    event_type: str
    field_key: str


V1_ORIGIN_TITLE = "Gundi v1 origin"


def v1_origin_field() -> Any:
    return Field(
        None,
        title=V1_ORIGIN_TITLE,
        description="For routes migrated from Gundi v1: each v1 config's name, link and settings "
                    "as they were at migration, with secrets redacted. Read-only; the share ignores it.",
    )


def v1_origin_ui(base: dict) -> None:
    """Hides the record from the form; the portal shows it behind a "Gundi v1 origin" button,
    only on routes whose config has it (routes migrated from v1)."""
    base["v1_origin"] = {"ui:widget": "hidden"}
    base["gundi:v1_origin"] = {"field": "v1_origin", "title": V1_ORIGIN_TITLE}


class EventsCompatibility(BaseModel):
    """v1 settings kept for migrated shares. None means "use the simple-mode default"."""
    # Each switch's default is the value the share uses when it is left alone, so the
    # form shows it; a stored None (older configs) still means that default.

    prepend_system_to_categories: Optional[bool] = Field(
        True,
        title="Prefix categories with the source name",
        description="Shared categories get the source name in front, like 'Serengeti-Wildlife', "
                    "so they stay apart from the destination's own.",
    )
    prepend_system_to_event_types: Optional[bool] = Field(
        True,
        title="Prefix event types with the source name",
        description="Shared event types get the source name in front, like 'Serengeti-Wildlife sighting'.",
    )
    prepend_system_to_event_titles: Optional[bool] = Field(
        True,
        title="Prefix event titles with the source name",
        description="Shared event titles get the source name in front, like 'Serengeti-Leopard near camp'.",
    )
    update_schema: Optional[bool] = Field(
        True,
        title="Allow updates to destination event types",
        description="Shared event types are created at each destination and kept up to date. "
                    "When off, events go only into event types the destination already has.",
    )
    delete_unmatched_events: Optional[bool] = Field(
        True,
        title="Remove destination copies when the source event is deleted",
        description="When an event is deleted at the source, its copy at each destination is deleted too.",
    )
    source_system_value: Optional[str] = Field(
        None,
        title="Source system code",
        description=(
            "Added in front of shared category and event type values, like 'serengeti_wildlife_sighting'. "
            "Changing it on an existing share copies its events again. Leave empty to use the site's name."
        ),
    )
    source_system_name: Optional[str] = Field(
        None,
        title="Source system display name",
        description=(
            "Added in front of shared names and titles, like 'Serengeti-Wildlife sighting'. "
            "Leave empty to use the site's name."
        ),
    )

    class Config:
        @staticmethod
        def schema_extra(schema: dict, model) -> None:
            """The two text boxes show only while a switch that uses them is on: the display
            name for any of the three prefixes, the code for categories or event types."""
            props = schema["properties"]
            name, code = props.pop("source_system_name"), props.pop("source_system_value")

            def all_off(*fields):
                return {"properties": {f: {"const": False} for f in fields}, "required": list(fields)}

            schema["if"] = all_off("prepend_system_to_categories", "prepend_system_to_event_types",
                                   "prepend_system_to_event_titles")
            schema["else"] = {
                "properties": {"source_system_name": name},
                "if": all_off("prepend_system_to_categories", "prepend_system_to_event_types"),
                "else": {"properties": {"source_system_value": code}},
            }


class ObservationsCompatibility(BaseModel):
    subject_additional: Optional[bool] = Field(None, title="Copy subject and source 'additional' data")
    src_user: Optional[str] = Field(None, title="Sharing user recorded in the lineage")


class SyncEventsConfig(PullActionConfiguration):
    """Shares events with another EarthRanger site."""

    run_on_schedule: bool = Field(
        False, title="Share events", description="Copy new and changed events to every destination."
    )
    event_types: List[str] = Field(
        default_factory=list, title="Event types to share", description="Leave empty to share all event types."
    )
    area_feature_groups: List[str] = Field(
        default_factory=list,
        title="Events area filter",
        description="Only share events inside these feature groups. Leave empty to share events anywhere.",
    )
    start_from: Optional[datetime] = Field(
        None, title="Start from", description="Where the first sync starts when no progress is recorded yet."
    )
    compatibility: EventsCompatibility = Field(
        default_factory=EventsCompatibility, title="Advanced (v1 compatibility)"
    )
    v1_origin: Optional[List[Dict[str, Any]]] = v1_origin_field()

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "event_types", "area_feature_groups", "compatibility", "start_from",
               "v1_origin"],
    )

    class Config:
        @staticmethod
        def schema_extra(schema: dict, model) -> None:
            # A plain $ref instead of pydantic's allOf wrapper: the form fills in the
            # switches' defaults only through a $ref, so an untouched switch shows its value.
            compatibility = schema["properties"]["compatibility"]
            compatibility.update(compatibility.pop("allOf")[0])

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        base = super().ui_schema(*args, **kwargs)
        base["event_types"] = {"items": {"gundi:reference": _reference("list_share_event_types")}}
        base["area_feature_groups"] = {"items": {"gundi:reference": _reference("list_feature_groups")}}
        base["start_from"] = {"ui:widget": "hidden"}
        # The prefix switches first, the text boxes they use right below them.
        base["compatibility"] = {"ui:order": [
            "prepend_system_to_categories", "prepend_system_to_event_types", "prepend_system_to_event_titles",
            "*", "delete_unmatched_events", "update_schema",
        ]}
        v1_origin_ui(base)
        base["gundi:share_preview"] = _share_preview("preview_events_share", "events", ["event_types"])
        return base


class SyncObservationsConfig(PullActionConfiguration):
    """Shares observations with another EarthRanger site."""

    run_on_schedule: bool = Field(
        False, title="Share subject tracks", description="Copy new track points to every destination."
    )
    subject_groups: List[str] = Field(
        default_factory=list, title="Subject groups to share", description="Leave empty to share all subject groups."
    )
    destination_subject_group: Optional[str] = Field(
        None,
        title="Destination subject group name",
        description="Shared subjects are added to this group at each destination. "
                    "Leave it empty to use the source site's name.",
    )
    area_feature_groups: List[str] = Field(
        default_factory=list,
        title="Tracks area filter",
        description="Only share points inside these feature groups. Leave empty to share points anywhere.",
    )
    remove_deleted_subjects: bool = Field(
        True,
        title="Remove subjects deleted at the source",
        description="Once a day, remove destination subjects whose devices were deleted at the source.",
    )
    start_from: Optional[datetime] = Field(
        None, title="Start from",
        description="For a subject's first sync only: shares points recorded after this time, "
                    "within the last 12 hours. An earlier time has no effect.",
    )
    compatibility: ObservationsCompatibility = Field(
        default_factory=ObservationsCompatibility, title="Advanced (v1 compatibility)"
    )
    v1_origin: Optional[List[Dict[str, Any]]] = v1_origin_field()

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "subject_groups", "destination_subject_group", "area_feature_groups",
               "remove_deleted_subjects", "compatibility", "start_from", "v1_origin"],
    )

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        base = super().ui_schema(*args, **kwargs)
        base["subject_groups"] = {"items": {"gundi:reference": _reference("list_subject_groups")}}
        base["area_feature_groups"] = {"items": {"gundi:reference": _reference("list_feature_groups")}}
        base["start_from"] = {"ui:widget": "hidden"}
        v1_origin_ui(base)
        base["gundi:share_preview"] = _share_preview("preview_subjects_share", "subjects", ["subject_groups"])
        return base

class ListShareEventTypesQuery(ReferenceActionConfiguration):
    """The site's active event types, v2 and v1, for Share Events (v1 types are shared too)."""


class ListFeatureGroupsQuery(ReferenceActionConfiguration):
    """The site's spatial feature groups."""
