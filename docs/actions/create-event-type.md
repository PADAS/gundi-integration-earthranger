# `create_event_type`

Adds an event type to the EarthRanger site, unless the site already has one with that value.

`action_create_event_type` — `app/actions/handlers.py`

## Who runs it

- **An operator**, from the portal: fill in the form and run the action.
- **Another integration** that sends events to this site and needs the event type they arrive as. It
  calls Gundi's action execute endpoint for this integration
  (`POST /v2/integrations/{id}/actions/create_event_type/execute/`) with the definition as
  `config_overrides`. The call runs with this integration's saved EarthRanger credentials, so the
  caller never handles them.

## What it does

1. Looks for an event type with the given `value`, among the v2 event types and the classic (v1) ones.
2. If one exists, changes nothing and reports it with its category, its geometry and whether it is
   active, so the caller can tell whether it fits. An inactive event type is found and left inactive.
3. Otherwise checks that the category exists, and creates the event type through EarthRanger's v2 API.
   An unknown category is refused, with the site's categories listed. Categories are not created.

## What it returns

| Field | Contents |
|-------|----------|
| `status` | `created` or `already_exists`. |
| `event_type` | The event type's value. |
| `category` | The category it was created in, or the existing event type's category. |
| `geometry_type` | `Point` or `Polygon`; the existing event type's geometry when it was found; empty when EarthRanger does not give one. |
| `is_active` | `true` for a new event type. For an existing one, whether it is active; empty when EarthRanger does not say. An inactive event type is not activated. |

`is_active` is the event type's own setting. An event type in an inactive category, or in a category
the EarthRanger account cannot see, is not found at all. The action then stops because the category
is not available, or tries to create the event type and EarthRanger refuses the second one with that
value.

The EarthRanger account needs permission to add event types.

## Configuration — `CreateEventTypeConfig`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The identifier: lowercase letters, digits and underscores. |
| `display` | string | — | The name EarthRanger shows. |
| `category` | string | — | An existing event category. The portal offers the site's categories (`list_event_categories`). |
| `geometry_type` | enum: `Point`, `Polygon` | `Point` | How events of this type are located. |
| `icon` | string | — | An EarthRanger event type icon name. EarthRanger uses its default when empty. |
| `default_priority` | int | `0` | `0`, `100`, `200` or `300`. |
| `form_schema` | object (JSON text in the portal) | no fields | The form as EarthRanger's v2 schema: an object with `json` and `ui`. |
