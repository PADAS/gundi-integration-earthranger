# `show_event_type`

Reads one event type from the EarthRanger site, with its form. Changes nothing.

`action_show_event_type` — `app/actions/handlers.py`

## Who runs it

- **An operator**, from the portal: fill in the form and run the action.
- **Another integration** that sends events to this site, before it runs [`update_event_type`](update-event-type.md), to keep what was edited in the form on the site. It calls Gundi's action execute
  endpoint for this integration (`POST /v2/integrations/{id}/actions/show_event_type/execute/`) with the
  settings as `config_overrides`. The call runs with this integration's saved EarthRanger
  credentials, so the caller never handles them.

## What it returns

| Field | Contents |
|-------|----------|
| `status` | `found`, `not_found` or `classic_event_type`. |
| `event_type` | The event type's value. |
| `display` | The name EarthRanger shows. Not given for `not_found`. |
| `category` | The event type's category. Not given for `not_found`. |
| `geometry_type` | The event type's geometry. Not given for `not_found`. |
| `is_active` | Whether the event type is active. An inactive type is still found. Not given for `not_found`. |
| `form_schema` | The form as EarthRanger's v2 schema, an object with `json` and `ui`; `null` when EarthRanger's answer holds no readable form. Only given for `found`: a classic (v1) type's form is in another format. |

## Configuration — `ShowEventTypeConfig`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The identifier of the event type to read. |
