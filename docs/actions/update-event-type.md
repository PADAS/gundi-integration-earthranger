# `update_event_type`

Replaces the display name and the form of an event type the EarthRanger site already has.

`action_update_event_type` — `app/actions/handlers.py`

## Who runs it

- **An operator**, from the portal: fill in the form and run the action.
- **Another integration** that sends events to this site, when its definition of the event type they
  arrive as has changed. It calls Gundi's action execute endpoint for this integration
  (`POST /v2/integrations/{id}/actions/update_event_type/execute/`) with the definition as
  `config_overrides`. The call runs with this integration's saved EarthRanger credentials, so the
  caller never handles them.

[`create_event_type`](create-event-type.md) never changes an existing event type; this action is
the one that does.

## What it does

1. Looks for a v2 event type with the given `value`, inactive ones included.
2. If there is one, sends EarthRanger the display name and the form, and nothing else. The form
   replaces the one on the site, including anything edited there. The category, the geometry, the
   icon, the default priority and whether the event type is active stay as they are.
3. If there is none, changes nothing. A classic (v1) event type with that value is reported as
   such: EarthRanger's v2 API cannot address it and its form is in another format.

A `readonly` key at the top of the form document is not part of the form: EarthRanger lifts it onto
the event type, so `"readonly": true` there makes the event type read-only and `false` makes it
editable again.

## What it returns

| Field | Contents |
|-------|----------|
| `status` | `updated`, `not_found` or `classic_event_type`. |
| `event_type` | The event type's value. |
| `category` | The event type's category. Not given for `not_found`. |
| `geometry_type` | The event type's geometry, as it was and still is. Not given for `not_found`. |
| `is_active` | Whether the event type is active. Not given for `not_found`. |

The EarthRanger account needs permission to change event types.

## Configuration — `UpdateEventTypeConfig`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The identifier of the event type to update. |
| `display` | string | — | The name EarthRanger shows. |
| `form_schema` | object (JSON text in the portal) | no fields | The form as EarthRanger's v2 schema: an object with `json` and `ui`. |
