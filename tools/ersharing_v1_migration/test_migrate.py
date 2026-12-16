"""Tests for the v1 -> v2 ER Sharing migration script. No network: v1 and v2 are faked."""
import argparse
import importlib.util
import os

import pytest

_spec = importlib.util.spec_from_file_location("migrate", os.path.join(os.path.dirname(__file__), "migrate.py"))
m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m)

SRC, DEST_A, DEST_B = "srca.pamdas.org", "desta.pamdas.org", "destb.pamdas.org"
OWNER = "00000000-0000-0000-0000-0000000000aa"


def route_row(rid, wave=1, events="no", tracks="yes", dests=DEST_A, event_ids="", track_ids="t1", source=SRC):
    row = [""] * 26
    row[m.R_ID], row[m.R_SOURCE], row[m.R_OWNER] = rid, source, "Owner"
    row[m.R_EVENTS], row[m.R_TRACKS], row[m.R_DESTS] = events, tracks, dests
    row[m.R_EVENT_IDS], row[m.R_TRACK_IDS], row[m.R_WAVE], row[m.R_REASONS] = event_ids, track_ids, wave, "why"
    return row


def dest_row(rid, host, key="", outbounds=""):
    row = [""] * 13
    row[m.D_ROUTE], row[m.D_HOST], row[m.D_PROVIDER_KEY], row[m.D_OUTBOUNDS] = rid, host, key, outbounds
    return row


def args(**kw):
    base = dict(route=None, v1_id=None, file=None, wave=None, include_routes_not_in_wave_1=False)
    base.update(kw)
    return argparse.Namespace(**base)


class FakeApi:
    base = "https://api.example.org"

    def __init__(self):
        self.secrets = set()
        self.posts, self.patches = [], []
        self.routes = {}

    def redact(self, text):
        return m.Api.redact(self, text)

    def post(self, path, body):
        self.posts.append((path, body))
        return {"id": f"new-{len(self.posts)}", "default_route": {"id": f"route-{len(self.posts)}"}}

    def patch(self, path, body):
        self.patches.append((path, body))
        self.routes[path.split("/")[3]] = body

    def get(self, path, raw=False):
        route_id = path.split("/")[3]
        body = self.routes[route_id]
        return {"destinations": [{"id": d} for d in body["destinations"]],
                "configuration": body.get("configuration")}


def fake_v1(inbound, outbound, groups):
    v1 = m.V1.__new__(m.V1)
    v1.inbound, v1.outbound, v1._dg = inbound, outbound, groups
    return v1


def tracks_config(cid, key=..., group="dg1", **state):
    st = dict(state)
    if key is not ...:
        st["provider_key"] = key
    return {"id": cid, "endpoint": f"https://{SRC}/api/v1.0", "owner": OWNER, "token": "src-token",
            "default_devicegroup": group, "state": st}


# ---- provider keys

def test_v1_key_defaults_only_when_missing():
    assert m.v1_provider_key({}) == "das_provider"
    assert m.v1_provider_key({"provider_key": "kws"}) == "kws"
    assert m.v1_provider_key({"provider_key": ""}) == ""


def test_v2_key_is_trimmed_and_falls_back():
    assert m.v2_provider_key("kws") == "kws"
    assert m.v2_provider_key(" kws ") == "kws"
    assert m.v2_provider_key("  ") == "das_provider"
    assert m.v2_provider_key(None) == "das_provider"


def test_route_with_a_key_v2_would_change_is_refused():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws ")},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/", "token": "d"}},
                 {"dg1": ["o1"]})
    with pytest.raises(m.RouteError, match="v2 would send provider key 'kws'"):
        m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws ", "o1")], v1, FakeApi())


def test_tracks_route_is_built_from_live_v1():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws", subject_group=" Group ")},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/api/v1.0", "token": "d"}},
                 {"dg1": ["o1"]})
    spec = m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, FakeApi())
    d = spec.dests[DEST_A]
    assert (d.tracks, d.events, d.provider_key, d.token) == (True, False, "kws", "d")
    assert spec.sync_observations["run_on_schedule"] is False
    assert spec.sync_observations["remove_deleted_subjects"] is False
    assert spec.sync_observations["destination_subject_group"] == "Group"


def test_disabled_outbound_in_the_device_group_is_refused():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws")}, {}, {"dg1": ["o1"]})
    with pytest.raises(m.RouteError, match="disabled"):
        m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, FakeApi())


def test_event_switch_reads_values_like_v1():
    assert m.event_switch({}, "update_schema") is True
    assert m.event_switch({"update_schema": "true"}, "update_schema") is True
    assert m.event_switch({"update_schema": False}, "update_schema") is False
    assert m.event_switch({"update_schema": None}, "update_schema") is False
    assert m.event_switch({"update_schema": ""}, "update_schema") is False


def test_subject_switch_reads_values_like_v1():
    assert m.subject_switch({}, "subject_additional") is True
    assert m.subject_switch({"subject_additional": "true"}, "subject_additional") is True
    assert m.subject_switch({"subject_additional": "No"}, "subject_additional") is False
    assert m.subject_switch({"subject_additional": 0}, "subject_additional") is False
    with pytest.raises(m.RouteError, match="can't read"):
        m.subject_switch({"subject_additional": " no "}, "subject_additional")
    with pytest.raises(m.RouteError, match="can't read"):
        m.subject_switch({"subject_additional": None}, "subject_additional")


def test_event_text_switch_is_on_in_v2():
    events = {"id": "e1", "endpoint": f"https://{SRC}/api/v1.0", "owner": OWNER, "token": "src-token",
              "state": {"dest_endpoint": f"https://{DEST_A}/api/v1.0", "dest_token": "dest-tok", "update_schema": "true"}}
    v1 = fake_v1({"e1": events}, {}, {})
    row = route_row("R1", events="yes", tracks="no", event_ids="e1", track_ids="")
    spec = m.build_route(row, [dest_row("R1", DEST_A)], v1, FakeApi())
    assert spec.sync_events["compatibility"]["update_schema"] is True


def test_subject_switch_v1_cannot_read_is_refused():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws", subject_additional="maybe")},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/", "token": "d"}},
                 {"dg1": ["o1"]})
    with pytest.raises(m.RouteError, match="can't read"):
        m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, FakeApi())


def test_track_look_back_is_v1s():
    assert m.track_look_back({}) == 12
    assert m.track_look_back({"look_back_window_hours": 168}) == 168
    assert m.track_look_back({"look_back_window_hours": 720}) == 720
    for bad in (721, 26000, -1, "-1"):
        with pytest.raises(m.RouteError, match="v2 takes 1 to 720"):
            m.track_look_back({"look_back_window_hours": bad})


@pytest.mark.parametrize("stored, hours", [("48", 48), (" 48 ", 48), (24.0, 24), (24.5, 24), (True, 1)])
def test_track_look_back_is_read_the_way_v1_reads_it(stored, hours):
    assert m.track_look_back({"look_back_window_hours": stored}) == hours


@pytest.mark.parametrize("stored", [None, "", "24.5", "a day", [24], float("inf")])
def test_a_look_back_v1_cannot_read_is_refused(stored):
    with pytest.raises(m.RouteError, match="v1 can't read either"):
        m.track_look_back({"look_back_window_hours": stored})


@pytest.mark.parametrize("stored", [0, "0", False, 0.9])
def test_no_look_back_in_v1_becomes_v2s_shortest(stored):
    assert m.track_look_back({"look_back_window_hours": stored}) == 1


def test_tracks_get_v1s_look_back():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws", look_back_window_hours=48)},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/", "token": "d"}},
                 {"dg1": ["o1"]})
    spec = m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, FakeApi())
    assert spec.sync_observations["compatibility"]["track_look_back_hours"] == 48


def test_a_look_back_longer_than_v2_takes_is_refused():
    v1 = fake_v1({"t1": tracks_config("t1", key="kws", look_back_window_hours=2190)},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/", "token": "d"}},
                 {"dg1": ["o1"]})
    with pytest.raises(m.RouteError, match="2190 hours"):
        m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, FakeApi())


# ---- choosing routes

PLAN = {"routes": [route_row("R001", track_ids="t1"), route_row("R002", wave=3, track_ids="t2")], "dests": []}


def test_routes_by_id_v1_id_and_file(tmp_path):
    f = tmp_path / "routes.txt"
    f.write_text("R001  # first\n")
    assert [r[0] for r in m.select_routes(PLAN, args(route=["R001"]))] == ["R001"]
    assert [r[0] for r in m.select_routes(PLAN, args(v1_id=["t1"]))] == ["R001"]
    assert [r[0] for r in m.select_routes(PLAN, args(file=str(f)))] == ["R001"]
    assert [r[0] for r in m.select_routes(PLAN, args(wave=1))] == ["R001"]


def test_routes_outside_wave_1_need_the_override():
    with pytest.raises(SystemExit, match="aren't in wave 1"):
        m.select_routes(PLAN, args(route=["R002"]))
    assert [r[0] for r in m.select_routes(PLAN, args(route=["R002"], include_routes_not_in_wave_1=True))] == ["R002"]


def test_unknown_id_is_refused():
    with pytest.raises(SystemExit, match="not a plan route id"):
        m.select_routes(PLAN, args(route=["R999"]))


# ---- names

def test_names_come_from_the_whole_plan():
    plan = {"routes": [route_row("R001"), route_row("R002"), route_row("R003", dests=DEST_B)]}
    names = m.plan_names(plan)
    assert names["R001"] == "ER Sharing: srca tracks to desta (R001)"
    assert names["R002"] == "ER Sharing: srca tracks to desta (R002)"
    assert names["R003"] == "ER Sharing: srca tracks to destb"


# ---- apply

class FakeV2:
    type_id = "er-type"
    actions = {"auth": "a-auth", "sync_events": "a-ev", "sync_observations": "a-obv"}

    def __init__(self, api):
        self.api = api
        self.planned_dests = {}
        self._by_host_owner = {}

    def route(self, route_id):
        return self.api.get(f"/v2/routes/{route_id}/")

    def connection(self, integration_id):
        return {"routing_rules": []}


def planned_route(rid, v2):
    d = m.DestSpec(host=DEST_A, token="d", tracks=True, provider_key="kws")
    key = (DEST_A, OWNER, "d")
    if key in v2.planned_dests:
        d.v2_action = "reuse (created earlier in this run)"
    else:
        d.v2_action, d.v2_name = "create", "desta - ER Sharing destination (Owner)"
        v2.planned_dests[key] = d
    return m.RouteSpec(route_id=rid, wave=1, source_host=SRC, owner_id=OWNER, owner_name="Owner", v2_owner_id=OWNER,
                       source_token="src-token", event_ids=[], track_ids=[f"t-{rid}"], dests={DEST_A: d},
                       sync_events=None, sync_observations={"run_on_schedule": False}, name=f"name {rid}",
                       source_action="create")


def test_a_new_destination_shared_by_two_routes_is_created_once(tmp_path):
    api = FakeApi()
    v2 = FakeV2(api)
    first, second = planned_route("R001", v2), planned_route("R002", v2)
    mapping_path = str(tmp_path / "mapping.json")
    mapping = {}
    m.apply_route(first, v2, mapping, mapping_path)
    m.apply_route(second, v2, mapping, mapping_path)
    destination_posts = [b for _, b in api.posts if not b["create_default_route"]]
    assert len(destination_posts) == 1
    assert first.dests[DEST_A].v2_id == second.dests[DEST_A].v2_id


def test_apply_creates_the_source_off_with_the_provider_key_mapping(tmp_path):
    api = FakeApi()
    v2 = FakeV2(api)
    spec = planned_route("R001", v2)
    mapping = {}
    m.apply_route(spec, v2, mapping, str(tmp_path / "mapping.json"))
    source = next(b for _, b in api.posts if b["create_default_route"])
    assert source["enabled"] is False
    obv = next(c for c in source["configurations"] if c["action"] == "a-obv")
    assert obv["data"]["run_on_schedule"] is False
    _, patch = api.patches[0]
    fm = patch["configuration"]["data"]["field_mappings"]
    assert fm == {spec.source_v2_id: {"obv": {spec.dests[DEST_A].v2_id: {
        "destination_field": "provider_key", "default": "kws"}}}}
    assert mapping["v1_configs"]["t-R001"]["route_id"] == spec.v2_route_id


# ---- secrets

def test_tokens_are_redacted():
    api = m.Api("https://example.org", "portal-secret")
    api.secrets.add("dest-secret")
    text = api.redact('{"token": "abc", "x": "dest-secret", "y": "portal-secret"}')
    assert "abc" not in text and "dest-secret" not in text and "portal-secret" not in text


# ---- review fixes

def test_destination_missing_one_kind_of_data_is_refused():
    events = {"id": "e1", "endpoint": f"https://{SRC}/api/v1.0", "owner": OWNER, "token": "src-token",
              "state": {"dest_endpoint": f"https://{DEST_A}/api/v1.0", "dest_token": "d"}}
    v1 = fake_v1({"e1": events, "t1": tracks_config("t1", key="kws")},
                 {"o1": {"id": "o1", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_A}/", "token": "d"},
                  "o2": {"id": "o2", "type_slug": "earth_ranger", "endpoint": f"https://{DEST_B}/", "token": "b"}},
                 {"dg1": ["o1", "o2"]})
    row = route_row("R1", events="yes", dests=f"{DEST_A}, {DEST_B}", event_ids="e1")
    plan_dests = [dest_row("R1", DEST_A, "kws", "o1"), dest_row("R1", DEST_B, "kws", "o2")]
    with pytest.raises(m.RouteError, match=f"no longer sends events to {DEST_B}"):
        m.build_route(row, plan_dests, v1, FakeApi())


def saved_source(enabled=False, **obv):
    data = {"run_on_schedule": False, **obv}
    return {"id": "src-1", "enabled": enabled,
            "configurations": [{"action": {"value": m.SYNC_OBSERVATIONS}, "data": data}]}


def test_source_settings_must_match_v1_apart_from_schedule():
    spec = planned_route("R001", FakeV2(FakeApi()))
    spec.sync_observations = {"run_on_schedule": False, "subject_groups": []}
    m.check_source_settings(spec, saved_source(run_on_schedule=True, subject_groups=[]))
    with pytest.raises(m.RouteError, match="differ from v1"):
        m.check_source_settings(spec, saved_source(subject_groups=["g"]))
    spec.sync_events = {"run_on_schedule": False}
    with pytest.raises(m.RouteError, match="no sync_events settings"):
        m.check_source_settings(spec, saved_source(subject_groups=[]))



def test_a_source_saved_before_the_look_back_setting_matches_the_12_hour_default():
    spec = planned_route("R001", FakeV2(FakeApi()))
    spec.sync_observations = {"run_on_schedule": False,
                              "compatibility": {"subject_additional": True, "track_look_back_hours": 12}}
    m.check_source_settings(spec, saved_source(compatibility={"subject_additional": True}))
    m.check_source_settings(spec, saved_source(compatibility={"subject_additional": True, "track_look_back_hours": None}))
    spec.sync_observations["compatibility"]["track_look_back_hours"] = 48
    # Saved before the setting existed, with a v1 look-back other than 12: the re-run says what to set.
    with pytest.raises(m.RouteError, match="set its look-back for late track points to 48 hours"):
        m.check_source_settings(spec, saved_source(compatibility={"subject_additional": True}))
    with pytest.raises(m.RouteError, match="differ from v1"):
        m.check_source_settings(spec, saved_source(compatibility={"subject_additional": True, "track_look_back_hours": None}))
    with pytest.raises(m.RouteError, match="differ from v1"):
        m.check_source_settings(spec, saved_source(compatibility={"subject_additional": False}))

def test_half_done_route_is_finished_only_while_its_source_is_off(tmp_path):
    api = FakeApi()
    v2 = FakeV2(api)
    spec = planned_route("R001", v2)
    spec.source_action, spec.source_v2_id, spec.v2_route_id = "resume", "src-1", "route-1"
    api.get = lambda path, raw=False: saved_source(enabled=True)
    with pytest.raises(m.RouteError, match="is turned on"):
        m.apply_route(spec, v2, {}, str(tmp_path / "mapping.json"))
    assert api.patches == []
    api.get = lambda path, raw=False: saved_source(run_on_schedule=True)
    with pytest.raises(m.RouteError, match="running on a schedule"):
        m.apply_route(spec, v2, {}, str(tmp_path / "mapping.json"))
    assert api.patches == []


def test_apply_exits_nonzero_when_a_route_is_refused(tmp_path, monkeypatch):
    plan = tmp_path / "plan.json"
    plan.write_text(m.json.dumps({"routes": [route_row("R001")], "dests": []}))
    token = tmp_path / "token"
    token.write_text("t")

    class Api:
        base = "https://api.example.org"

        def __init__(self, *a):
            pass

        def redact(self, text):
            return text

    class V2:
        def __init__(self, api):
            pass

        def missing_actions(self):
            return []

    def refuse(*a):
        raise m.RouteError("drift")

    monkeypatch.setattr(m, "Api", Api)
    monkeypatch.setattr(m, "V1", lambda api: None)
    monkeypatch.setattr(m, "V2", V2)
    monkeypatch.setattr(m, "build_route", refuse)
    code = m.main(["--route", "R001", "--apply", "--plan", str(plan), "--token-file", str(token),
                   "--mapping", str(tmp_path / "mapping.json")])
    assert code == 2


# ---- v1 origin record

def test_v1_origin_record_keeps_settings_and_redacts_secrets():
    config = tracks_config("t1", key="kws", last_run="2026-01-01", warning="slow", src_user="u")
    config.update(name="ER2ER tracks", type_slug="er2er_subject_sharing", password="pw", login="me")
    v1 = fake_v1({"t1": config},
                 {"o1": {"id": "o1", "name": "Dest A", "type_slug": "earth_ranger", "owner": "dest-org",
                         "endpoint": f"https://{DEST_A}/", "token": "dest-secret"}},
                 {"dg1": ["o1"]})
    api = FakeApi()
    spec = m.build_route(route_row("R1"), [dest_row("R1", DEST_A, "kws", "o1")], v1, api)
    [item] = spec.sync_observations["v1_origin"]
    assert item["url"] == "https://api.example.org/integrations/inboundconfigurations/t1/edit"
    assert (item["inbound_id"], item["name"], item["type_slug"]) == ("t1", "ER2ER tracks", "er2er_subject_sharing")
    s = item["settings"]
    assert (s["token"], s["password"], s["login"]) == ("[redacted]", "[redacted]", "me")
    assert s["state"] == {"provider_key": "kws", "src_user": "u"}
    assert s["destinations"] == [{"id": "o1", "name": "Dest A", "owner": "dest-org",
                                  "endpoint": f"https://{DEST_A}/", "token": "[redacted]"}]
    text = m.json.dumps(spec.sync_observations)
    assert "src-token" not in text and "dest-secret" not in text and "pw" not in text


def test_empty_secrets_stay_empty():
    assert m.redact_secrets({"token": "", "password": None, "api_secret": "x", "state": {"dest_token": "y"}}) == {
        "token": "", "password": None, "api_secret": "[redacted]", "state": {"dest_token": "[redacted]"}}


def test_v1_origin_is_stamped_when_the_route_is_written(tmp_path):
    api = FakeApi()
    v2 = FakeV2(api)
    spec = planned_route("R001", v2)
    spec.sync_observations["v1_origin"] = [{"inbound_id": "t-R001", "migrated_at": None}]
    m.apply_route(spec, v2, {}, str(tmp_path / "mapping.json"))
    source = next(b for _, b in api.posts if b["create_default_route"])
    obv = next(c for c in source["configurations"] if c["action"] == "a-obv")
    assert obv["data"]["v1_origin"][0]["migrated_at"].endswith("Z")


# ---- reviewer: destination names and extra routes

def er_integration(iid, name, token, **extra):
    return {"id": iid, "name": name, "enabled": True, **extra,
            "configurations": [{"action": {"value": m.AUTH}, "data": {"authentication_type": "token", "token": token}},
                               *extra.pop("configurations", [])]}


class ResolveV2:
    type_id = "er-type"

    def __init__(self, at_site=(), routes=None, rules=None):
        self.at_site = list(at_site)
        self.routes, self.rules = routes or {}, rules or {}
        self.planned_dests, self.planned_names = {}, set()

    def er_integrations(self, host, owner_id):
        return [i for i in self.at_site if i.get("host", DEST_A) == host]

    def name_taken(self, name):
        return any(i["name"] == name for i in self.at_site)

    def count_at_site(self, host):
        return len(self.at_site)

    def route(self, route_id):
        return self.routes[route_id]

    def connection(self, integration_id):
        return {"routing_rules": [{"id": r} for r in self.rules.get(integration_id, [])]}


def new_spec(rid, token):
    d = m.DestSpec(host=DEST_A, token=token, tracks=True, provider_key="kws")
    return m.RouteSpec(route_id=rid, wave=1, source_host=SRC, owner_id=OWNER, owner_name="Owner", v2_owner_id=OWNER,
                       source_token="src-token", event_ids=[], track_ids=[f"t-{rid}"], dests={DEST_A: d},
                       sync_events=None, sync_observations={"run_on_schedule": False})


BASE_NAME = "desta - ER Sharing destination (Owner)"


def test_destination_with_another_token_gets_its_own_name():
    v2 = ResolveV2(at_site=[er_integration("old", BASE_NAME, "other-token")])
    spec = new_spec("R007", "d")
    m.resolve(spec, v2, {}, "source R007")
    assert (spec.dests[DEST_A].v2_action, spec.dests[DEST_A].v2_name) == ("create", f"{BASE_NAME} (R007)")


def test_two_new_destinations_with_different_tokens_get_different_names():
    v2 = ResolveV2()
    first, second = new_spec("R001", "token-1"), new_spec("R002", "token-2")
    m.resolve(first, v2, {}, "source R001")
    m.resolve(second, v2, {}, "source R002")
    assert first.dests[DEST_A].v2_name == BASE_NAME
    assert second.dests[DEST_A].v2_name == f"{BASE_NAME} (R002)"


def test_no_free_destination_name_is_refused():
    v2 = ResolveV2(at_site=[er_integration("a", BASE_NAME, "x"), er_integration("b", f"{BASE_NAME} (R007)", "y")])
    with pytest.raises(m.RouteError, match="no free name"):
        m.resolve(new_spec("R007", "d"), v2, {}, "source R007")


def migrated_source_v2(extra_rules=()):
    spec = new_spec("R001", "d")
    source = er_integration("src-1", "source R001", "src-token", host=SRC, default_route={"id": "route-1"},
                            configurations=[{"action": {"value": m.SYNC_OBSERVATIONS},
                                             "data": {"run_on_schedule": False}}])
    dest = er_integration("dest-1", BASE_NAME, "d")
    fm = {"src-1": {"obv": {"dest-1": {"destination_field": "provider_key", "default": "kws"}}}}
    v2 = ResolveV2(at_site=[source, dest],
                   routes={"route-1": {"destinations": [{"id": "dest-1"}],
                                       "configuration": {"data": {"field_mappings": fm}}}},
                   rules={"src-1": ["route-1", *extra_rules]})
    return spec, v2


def test_migrated_route_is_complete_when_the_source_is_only_in_its_own_route():
    spec, v2 = migrated_source_v2()
    m.resolve(spec, v2, {}, "source R001")
    assert spec.source_action == "exists"


def test_source_in_an_extra_route_is_refused():
    spec, v2 = migrated_source_v2(extra_rules=["route-9"])
    with pytest.raises(m.RouteError, match="also in route.*route-9"):
        m.resolve(spec, v2, {}, "source R001")


# ---- dev test mode

def dev_test_specs(order):
    specs = {"R001": new_spec("R001", "real-1"), "R002": new_spec("R002", "real-1"), "R003": new_spec("R003", "real-2")}
    specs["R003"].source_token = "src-token-2"
    for rid in order:
        m.make_dev_test(specs[rid], "dev-org", "Gundi Engineering Test")
    return {rid: specs[rid] for rid in order}


def test_dev_test_swaps_owner_and_tokens_for_placeholders():
    specs = dev_test_specs(["R001", "R002", "R003"])
    first, second, other = specs["R001"], specs["R002"], specs["R003"]
    assert (first.owner_id, first.owner_name) == ("dev-org", "Gundi Engineering Test")
    assert first.source_token.startswith("placeholder-source-srca.pamdas.org-")
    assert first.source_token != other.source_token
    assert first.dests[DEST_A].token == second.dests[DEST_A].token
    assert first.dests[DEST_A].token.startswith("placeholder-destination-desta.pamdas.org-")
    assert other.dests[DEST_A].token != first.dests[DEST_A].token
    text = repr(list(specs.values())) + repr([d.token for s in specs.values() for d in s.dests.values()])
    assert "real-1" not in text and "real-2" not in text and "src-token" not in text


def test_dev_test_placeholders_are_the_same_for_a_subset_or_another_order():
    full = dev_test_specs(["R001", "R002", "R003"])
    for order in (["R003"], ["R003", "R001"], ["R002", "R003", "R001"]):
        rerun = dev_test_specs(order)
        for rid, spec in rerun.items():
            assert spec.source_token == full[rid].source_token
            assert spec.dests[DEST_A].token == full[rid].dests[DEST_A].token


def test_dev_test_rerun_of_one_route_recognizes_its_source_and_destination():
    first_run = dev_test_specs(["R001", "R003"])["R003"]
    rerun = dev_test_specs(["R003"])["R003"]
    source = er_integration("src-3", "source R003", first_run.source_token, host=SRC,
                            default_route={"id": "route-3"},
                            configurations=[{"action": {"value": m.SYNC_OBSERVATIONS},
                                             "data": {"run_on_schedule": False}}])
    dest = er_integration("dest-3", BASE_NAME, first_run.dests[DEST_A].token)
    fm = {"src-3": {"obv": {"dest-3": {"destination_field": "provider_key", "default": "kws"}}}}
    v2 = ResolveV2(at_site=[source, dest],
                   routes={"route-3": {"destinations": [{"id": "dest-3"}],
                                       "configuration": {"data": {"field_mappings": fm}}}},
                   rules={"src-3": ["route-3"]})
    rerun.owner_id = rerun.v2_owner_id = OWNER   # the fake integrations are owned by OWNER
    m.resolve(rerun, v2, {}, "source R003")
    assert rerun.source_action == "exists"
    assert rerun.dests[DEST_A].v2_action == "reuse"


def test_dev_test_never_runs_against_prod():
    with pytest.raises(SystemExit, match="never runs against prod"):
        m.main(["--route", "R001", "--dev-test-org", "dev-org"])



# ---- ER2ER workspace

def test_source_and_destination_are_owned_by_the_workspace(tmp_path):
    api = FakeApi()
    v2 = FakeV2(api)
    spec = planned_route("R001", v2)
    spec.v2_owner_id = "er2er-workspace"
    m.apply_route(spec, v2, {}, str(tmp_path / "mapping.json"))
    assert {b["owner"] for _, b in api.posts} == {"er2er-workspace"}


def test_a_route_without_a_workspace_is_refused():
    v2 = FakeV2(FakeApi())
    spec = planned_route("R001", v2)
    spec.v2_owner_id = ""
    with pytest.raises(m.RouteError, match="no v2 workspace"):
        m.resolve(spec, v2, {}, "name R001")
