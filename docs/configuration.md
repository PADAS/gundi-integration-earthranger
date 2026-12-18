# Configuration reference

Every action's config model lives in `app/actions/configurations.py`. Each is configured per-connection in
the Gundi portal. This page collects every field in one place; the per-action pages add behavioral context.

## `AuthenticateConfig` — `auth`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `authentication_type` | enum: `token`, `username_password` | `token` | Selects which credential fields apply. |
| `token` | secret string | — | Used when type is `token`. |
| `username` | string | — | Used when type is `username_password`. |
| `password` | secret string | — | Used when type is `username_password`. |

The ER **base URL** comes from the integration record, not this config.

## `ShowPermissionsConfig` — `show_permissions`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `include_subjects_from_subgroups_in_parent` | bool | `True` | Include sub-group subjects when listing a parent group's subjects. |

## `CreateEventTypeConfig` — `create_event_type`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The event type's identifier: lowercase letters, digits and underscores. |
| `display` | string | — | The name EarthRanger shows. |
| `category` | string | — | An existing event category. |
| `geometry_type` | enum: `Point`, `Polygon` | `Point` | How events of this type are located. |
| `icon` | string | — | An EarthRanger event type icon name. |
| `default_priority` | int | `0` | `0`, `100`, `200` or `300`. |
| `form_schema` | object (JSON text in the portal) | no fields | The form as EarthRanger's v2 schema (`json` and `ui`). |

## `UpdateEventTypeConfig` — `update_event_type`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The identifier of the event type to update. |
| `display` | string | — | The name EarthRanger shows. |
| `form_schema` | object (JSON text in the portal) | no fields | The form as EarthRanger's v2 schema (`json` and `ui`). Replaces the event type's form. |

## `ShowEventTypeConfig` — `show_event_type`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The identifier of the event type to read. |

## `CreateEventCategoryConfig` — `create_event_category`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The category's identifier: lowercase letters, digits and underscores. |
| `display` | string | — | The name EarthRanger shows, up to 100 characters. |

## `AddChoiceOptionsConfig` — `add_choice_options`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `field` | string | — | The choice list's name, as the event form's field refers to it. |
| `options` | list (JSON text in the portal) | — | The options the list should offer: `value`, `display` and an optional `ordernum` each. |
| `dry_run` | bool | `false` | Report what would be added without changing the site. |

## `PullEventsConfig` — `pull_events`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `start_datetime` | ISO-8601 string | **required** | First-run window start (applies to `filter_date_field`). Ignored once the watermark advances. |
| `end_datetime` | ISO-8601 string | none | Optional window ceiling; sent every run. |
| `filter_date_field` | enum: `updated_at`, `created_at`, `event_time` | `updated_at` | Which ER timestamp the window applies to. |
| `force_run_since_start` | bool | `False` | Reset the watermark for one run. |
| `event_types` | list[str] | `[]` | ER event-type slugs. Empty = no filter. |
| `event_categories` | list[str] | `[]` | ER event-category slugs (AND-combined with types). Empty = no filter. |
| `include_attachments` | bool | `False` | Forward files attached to ER events (photos, documents) to Gundi as event attachments. Off by default. |
| `run_on_schedule` | bool | `False` | Enable scheduled pulling. |

## `PullObservationsConfig` — `pull_observations`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `start_datetime` | ISO-8601 string | **required** | First-run window start. Ignored once the watermark advances. |
| `end_datetime` | ISO-8601 string | none | Optional window ceiling; sent every run. |
| `subject_group_ids` | list[str] | `[]` | ER subject-group UUIDs (resolved recursively). Empty = no filter. |
| `subwindow_days` | int | `1` | Backfill slice width in days. |
| `force_run_since_start` | bool | `False` | Reset the watermark for one run. |
| `continue_immediately` | bool | `False` | Self-re-trigger the next backfill chunk via PubSub instead of waiting for the next tick. |
| `run_on_schedule` | bool | `False` | Enable scheduled pulling. |

!!! tip "`run_on_schedule` defaults to off"
    The base `PullActionConfiguration` defaults `run_on_schedule` to `True`, but both pull actions here
    override it to `False` — this integration is most often deployed only as a destination, so scheduled
    pulling is opt-in per connection.

See [State & scheduling](state-and-scheduling.md) for watermark, backfill, and scheduling semantics.

## `List*Query` models — reference actions

| Model | Field | Type | Notes |
|-------|-------|------|-------|
| `ListEventTypesQuery` | — | — | No fields; lists every event type visible to this integration's credentials. |
| `ListEventCategoriesQuery` | — | — | No fields; lists every event category visible to this integration's credentials. |
| `ListSubjectTypesQuery` | — | — | No fields; lists the subject subtypes observed on the site, grouped by subject type. |
| `ListEventTypeFieldsQuery` | `event_type` | string | ER event-type slug (e.g. `rhino_carcass`). Unknown slug → error. |
| `ListEventFieldValuesQuery` | `event_type` | string | Same as above. |
| `ListEventFieldValuesQuery` | `field_key` | string | Field key from that event type's schema. Unknown key → error. |

These are stateless config-time lookups, not scheduled actions — see [Reference actions](actions/reference-actions.md)
for what they return and how the portal uses them.

## Environment variables

### Reference-action registration

`list_event_types`, `list_event_categories`, `list_event_type_fields`, `list_event_field_values`, and
`list_subject_types` always register with `"type": "reference"` when this runner self-registers with Gundi. The former
`REGISTER_REFERENCE_ACTIONS` gate was removed once the Gundi API accepted that type
([PADAS/cdip#461](https://github.com/PADAS/cdip/pull/461)); setting the variable now has no effect.
