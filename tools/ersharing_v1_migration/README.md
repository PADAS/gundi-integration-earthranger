# ER Sharing: move v1 shares to v2 routes

`migrate.py` turns Gundi v1 EarthRanger-to-EarthRanger shares (`er2er` events and
`er2er_subject_sharing` tracks) into Gundi v2 routes on the `earth_ranger`
integration type, following the route plan (`plan.json`).

It only needs Python 3.9+ and the standard library.

## What you need

- `plan.json` next to the script (or `--plan <path>`). It's made by the planning
  script `build.py` and holds no secrets.
- A portal token for the API in `~/.config/gundi/portal-token-prod` (or
  `--token-file`).
- For `--apply`: the `earth_ranger` type in v2 must have the `sync_events` and
  `sync_observations` actions. The script checks for them and refuses to write
  until they're there.

## Pick routes

These options can be combined:

```bash
python3 migrate.py --route R073 R021        # plan route ids
python3 migrate.py --v1-id <v1 config id>   # the route that holds this v1 config
python3 migrate.py --file routes.txt        # ids separated by spaces, commas or lines; # starts a comment
python3 migrate.py --wave 1                 # every wave 1 route
```

Routes outside wave 1 are refused unless you pass `--include-routes-not-in-wave-1`.

## Dry run (the default)

Without `--apply`, the script only reads. For each route it prints:

- the source integration it would create
- the `sync_events` and `sync_observations` settings, including the
  `v1_origin` record (see below)
- each destination it would reuse or create
- the provider key v1 sends and the key v2 will send
- the route's field mappings

At the end it prints a summary with the reason for every refused route.

## Apply

```bash
python3 migrate.py --route R073 --apply
```

It prints the dry run first. Then it asks you to type `apply <count> to <api host>`
before it writes anything.

Everything a route creates (source, route and destinations) is owned by the
"ER2ER Sharing" workspace (`--workspace`, default `ER2ER_WORKSPACE_ID`), not by
the org that owns the share in v1. That way no customer org can read the token
of a destination site it doesn't belong to. Support moves routes to other
workspaces from there. The v1 owner of the share and of each destination is kept
in the v1 origin record and in the destination's name.

For each route it:

1. Creates any missing destinations: `earth_ranger` integrations at the destination
   site, owned by the workspace, with the v1 token.
2. Creates the source integration with its default route. The integration is off
   (`enabled: false`), and `run_on_schedule` is off on both sync actions.
   "Remove subjects deleted at the source" (`remove_deleted_subjects`) is off on
   `sync_observations`: v1 never removed subjects, and v1 destination tokens can't
   read the destination's subject groups, which that removal needs.
3. Adds the destinations to the route. For tracks, it also sets each destination's
   provider key as a route field mapping:
   `field_mappings[<source id>]["obv"][<destination id>] = {"destination_field": "provider_key", "default": <key>}`.
4. Reads the route back and checks the destinations and provider keys.
5. Saves the ids in `mapping.json`, both by plan route and by v1 config id.

## Gundi v1 origin record

Both sync actions get a `v1_origin` list, with one item for each v1 config merged
into the route. The portal shows it as "Gundi v1 origin". Each item has:

- `inbound_id`, `name` and `type_slug` of the v1 config
- `url`: its v1 page, `<api>/integrations/inboundconfigurations/<id>/edit`
- `migrated_at`: when the route was written (empty in the dry run)
- `settings`: the whole v1 config as it was at migration, including its v1 `owner`.
  For tracks, this includes the device group's destinations, each with its v1 `owner`. Run status (`error`, `warning`, `last_run`,
  `last_successful_run`, `versions_mismatch`, `v1_restricted_skipped`) is left
  out.

Every value whose key contains `token`, `password` or `secret` is saved as
`"[redacted]"`, and empty values stay empty. As a last check, the route is refused
if any token or password read from v1 still appears in the record.

## Safety checks

- **Live v1 data:** tokens and settings come from the v1 API at run time, never
  from the plan. Tokens are never printed.
- **Plan drift:** a route is refused if its v1 configs are no longer enabled, or
  if v1 now sends to destinations the plan doesn't list. It's also refused if a
  destination no longer gets every kind of data in the route (events, tracks),
  because v2 sends all of the route's data to every destination.
- **Provider keys:** a route is refused if v1 now uses a different provider key,
  or if v2 would send a different key than v1. For example, v2 trims spaces from
  the key.
- **Data v2 can't hold:** a route is refused if one destination would need two
  tokens.
- **Switches:** on/off settings are read the way v1 reads them. For events, any
  filled-in value counts as on (the text "true" is on), and a missing one is on.
  For tracks, v1's yes/no spellings are read (true/false, yes/no, on/off, t/f,
  y/n, 1/0, in any case but without spaces); a route with any other value is
  refused, because v1 can't read it either.
- **Late track points:** v1's `look_back_window_hours` becomes the share's
  "look back for late track points" setting (12 when v1 has none). The value is
  read as v1 reads it, so "48" is 48 and 24.5 is 24. v2 takes 1 hour to 30 days:
  0 in v1 becomes 1 hour, and a route that looks back more than 30 days or a
  negative number of hours is refused. So is one whose value v1 can't read
  either (null, or text that isn't a whole number).
- **Destination reuse:** a destination is reused only when it's an EarthRanger
  integration at the same site, in the same workspace and with the same token. Several
  routes in one run share a destination created earlier in that run.
- **Destination names:** v2 names are unique per integration type, so a new
  destination is named `<site> - ER Sharing destination (<v1 owner>)` only while no
  other EarthRanger integration uses that name. Otherwise it gets the plan route id
  as a suffix, for example a second destination at the same site with another token.
  The route is refused when both names are taken.
- **Extra routes:** v2 sends a source's data to every route it's in. A source made
  by this script counts as done, or gets finished, only while its own route is the
  only route it's in.
- **Source reuse:** the source integration is matched only by the name this script
  gives it, so another connection in the workspace is never reused. Reusing one would
  start sending this share's data to that connection's existing destinations.
- **Safe to re-run:** a route that's already complete is skipped. A route left
  half-done (integration created, no destinations yet) is finished on the next run.
  Either way, the integration's saved sync settings must still match v1 (apart from
  `run_on_schedule` and `start_from`). A half-done route is finished only while its
  integration is off and both sync actions have `run_on_schedule` off. The script
  reads the integration again right before it writes.
- **Exit code:** 0 when every route is ready or written, 2 when any route was
  refused, 1 when a write failed or wasn't confirmed.

## v1 calls

The script reads v1 only through these calls:

- `GET /api/v1.0/integrations/inbound/configurations?enabled=true`
- `GET /api/v1.0/integrations/outbound/configurations`
- `GET /integrations/devicegroups/<id>/destinations`

Never add `?inbound_id=` to the outbound list: with it, v1 creates a Device.
