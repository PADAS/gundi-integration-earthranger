# `create_event_category`

Adds an event category to the EarthRanger site, unless it already has one with that value.

`action_create_event_category` — `app/actions/handlers.py`

## Who runs it

- **An operator**, from the portal: fill in the form and run the action.
- **Another integration** that sends events to this site, when its event types go in a category of
  their own, before it runs [`create_event_type`](create-event-type.md), which needs the category
  to exist. It calls Gundi's action execute endpoint for this integration
  (`POST /v2/integrations/{id}/actions/create_event_category/execute/`) with the settings as
  `config_overrides`. The call runs with this integration's saved EarthRanger credentials, so the
  caller never handles them.

## What it does

1. Looks for a category with the given `value`, inactive ones included.
2. If there is one, changes nothing and reports it, with its display name and whether it is active.
3. If there is none, creates it, active.

## What it returns

| Field | Contents |
|-------|----------|
| `status` | `created` or `already_exists`. |
| `category` | The category's value. |
| `display` | The category's display name: the one asked for when created, the site's when it already exists. |
| `is_active` | Whether the category is active. |

The EarthRanger account needs permission to add event categories.

## Configuration — `CreateEventCategoryConfig`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `value` | string | — | The category's identifier: lowercase letters, digits and underscores. |
| `display` | string | — | The name EarthRanger shows, up to 100 characters. |
