# `add_choice_options`

Adds the options an event form's choice list is missing.

`action_add_choice_options` — `app/actions/handlers.py`

## Who runs it

- **An operator**, from the portal: fill in the form and run the action.
- **Another integration** that sends events to this site, for each choice-list field of an event
  type it creates. It calls Gundi's action execute endpoint for this integration
  (`POST /v2/integrations/{id}/actions/add_choice_options/execute/`) with the settings as
  `config_overrides`. The call runs with this integration's saved EarthRanger credentials, so the
  caller never handles them.

## What it does

1. Reads every option of the choice list, inactive ones included. A list EarthRanger has never
   seen is an empty one.
2. Adds each asked-for option whose `value` the list does not hold, active. An option the list
   already holds is left as it is, even when its display name differs or it is inactive.
3. Removes nothing. The site's active options that were not asked for are named in `stale`; they
   may be the site's own.

An option EarthRanger refuses (HTTP 400, 413 or 422) does not fail the action: it is reported in
`refused` with EarthRanger's answer, and the remaining options are still added. After three refusals
running the rest are not sent and are counted in `not_attempted`. Any other failure, such as missing
permission, fails the action as usual.

With `dry_run`, nothing is written and `added` names what would be.

## What it returns

| Field | Contents |
|-------|----------|
| `status` | `ok`, or `refused` when EarthRanger refused at least one option. |
| `field` | The choice list's name. |
| `dry_run` | Whether this was a preview. |
| `added` | The values added (or, in a preview, that would be). |
| `already_present` | How many asked-for options the list already held. |
| `stale` | The list's active values that were not asked for. |
| `refused` | One entry per refused option: `value`, `status_code` and `error` (EarthRanger's answer, with secret-looking keys masked, up to 500 characters). |
| `not_attempted` | How many options were not sent after the list was given up on. |

The EarthRanger account needs permission to add choices.

## Configuration — `AddChoiceOptionsConfig`

| Field | Type | Default | Notes |
|-------|------|---------|-------|
| `field` | string | — | The choice list's name, as the event form's field refers to it. |
| `options` | list (JSON text in the portal) | — | `[{"value": "lion", "display": "Lion"}]`; an optional `ordernum` sets an option's position. Each value once. |
| `dry_run` | bool | `false` | Report what would be added without changing the site. |
