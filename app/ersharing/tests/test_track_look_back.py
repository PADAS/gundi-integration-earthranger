"""How far back late track points are looked for, and the hourly re-read by arrival time."""
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.actions.configurations import SyncObservationsConfig
from app.ersharing.modes import compatibility_overrides, observation_settings
from app.ersharing.observations import CLOCK_SKEW, Assignment, advance, arrived_since, is_new, note_read, SHORT_OVERLAP
from app.ersharing.reporting import DestinationReport
from app.ersharing.state import OBSERVATIONS_ACTION, Marker, ShareState
from app.ersharing.sync_observations import _share_subject
from app.ersharing.tests.fakes import FakeSite, InMemoryStateManager, make_observation

SOURCE_URL = "https://sitea.pamdas.org"
NOW = datetime(2026, 10, 2, 12, tzinfo=timezone.utc)
SUBJECT = {"id": "s1", "name": "Leo"}
ASSIGNMENTS = {"s1": [Assignment("src-1", datetime(2026, 1, 1, tzinfo=timezone.utc), None)]}


def point(recorded, created):
    return {"recorded_at": recorded.isoformat(), "created_at": created.isoformat()}


def config(**compatibility):
    return SyncObservationsConfig.parse_obj({"compatibility": compatibility})


# --- The setting -------------------------------------------------------------------------

def test_the_look_back_is_12_hours_unless_set():
    assert observation_settings(SOURCE_URL, config()).look_back == timedelta(hours=12)
    assert observation_settings(SOURCE_URL, config(track_look_back_hours=None)).look_back == timedelta(hours=12)
    assert observation_settings(SOURCE_URL, config(track_look_back_hours=168)).look_back == timedelta(hours=168)


def test_a_longer_look_back_is_a_compatibility_override():
    assert compatibility_overrides(config(), SOURCE_URL) == []
    assert compatibility_overrides(config(track_look_back_hours=48), SOURCE_URL) == ["track_look_back_hours"]


def test_the_form_shows_the_default_look_back():
    schema = SyncObservationsConfig.schema()
    assert schema["properties"]["compatibility"]["$ref"] == "#/definitions/ObservationsCompatibility"
    assert schema["definitions"]["ObservationsCompatibility"]["properties"]["track_look_back_hours"]["default"] == 12


@pytest.mark.parametrize("hours", [0, -1, 24 * 30 + 1])
def test_a_look_back_out_of_range_is_refused(hours):
    with pytest.raises(ValidationError):
        config(track_look_back_hours=hours)


# --- Reading by arrival time ----------------------------------------------------------------

def test_no_arrival_filter_until_every_destination_had_a_full_reread():
    reread = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(hours=12), full_reread=True)
    fresh = advance(None, [point(NOW, NOW)], NOW)
    later = NOW + timedelta(hours=1)
    assert arrived_since([reread], later - timedelta(hours=12)) == NOW - CLOCK_SKEW
    assert arrived_since([reread, fresh], later - timedelta(hours=12)) is None
    assert arrived_since([reread, None], later - timedelta(hours=12)) is None
    assert arrived_since([], later) is None


def test_no_arrival_filter_when_the_read_reaches_further_back_than_the_last_one():
    reread = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(hours=12), full_reread=True)
    assert arrived_since([reread], NOW - timedelta(hours=13)) is None  # the look-back was made longer


def test_the_earliest_reread_of_all_destinations_is_used():
    a = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(hours=12), full_reread=True)
    b = note_read(a, NOW + timedelta(hours=1), NOW - timedelta(hours=11), full_reread=True)
    assert arrived_since([b, a], NOW) == NOW - CLOCK_SKEW


def test_a_point_recorded_days_ago_that_arrives_late_is_new_for_the_hourly_reread():
    marker = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(days=7), full_reread=True)
    run_at = NOW + timedelta(minutes=5)
    fresh = point(run_at, run_at)
    late = point(NOW - timedelta(days=3), NOW + timedelta(minutes=2))
    marker = note_read(advance(marker, [fresh], run_at), run_at, marker.since - SHORT_OVERLAP, full_reread=False)
    assert not is_new(late, marker)
    assert is_new(late, marker, full_reread=True)
    assert not is_new(fresh, marker, full_reread=True)


def test_advance_keeps_the_last_reread():
    marker = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(hours=12), full_reread=True)
    later = NOW + timedelta(minutes=5)
    assert advance(marker, [point(later, later)], later).reread == [NOW, NOW - timedelta(hours=12)]


# --- One subject, end to end ----------------------------------------------------------------

async def share(source, dest, state, settings, now):
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", now)
    return await _share_subject(*args)


@pytest.fixture
def setting():
    state = ShareState("i1", manager=InMemoryStateManager())
    source, dest = FakeSite(SOURCE_URL, role="source"), FakeSite()
    return state, source, dest


@pytest.mark.asyncio
async def test_the_hourly_reread_looks_back_as_far_as_set(setting):
    state, source, dest = setting
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW))
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=72))
    await share(source, dest, state, settings, NOW)
    # The first full re-read has nothing to narrow on, so it reads the whole window.
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=72), None)]
    # It found nothing, but is noted, so the next one reads only what arrives after it.
    marker = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    assert marker.reread == [NOW, NOW - timedelta(hours=72)]


@pytest.mark.asyncio
async def test_the_next_hourly_reread_asks_only_for_points_that_arrived_since_and_shares_them(setting):
    state, source, dest = setting
    last_reread = NOW - timedelta(hours=1)
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(
        since=NOW, advanced_at=NOW, created_since=NOW,
        short_reads=[[last_reread, NOW - timedelta(hours=73)], [NOW - timedelta(minutes=5), NOW - timedelta(minutes=10)]],
        reread=[last_reread, NOW - timedelta(hours=73)]))
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    late = make_observation("src-1", (NOW - timedelta(days=2)).isoformat(),
                            created_at=(NOW - timedelta(minutes=30)).isoformat())
    seen = make_observation("src-1", (NOW - timedelta(days=2, hours=1)).isoformat(),
                            created_at=(NOW - timedelta(hours=2)).isoformat())
    source.observations = {"s1": [seen, late]}
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=72))
    await share(source, dest, state, settings, NOW)
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=72), last_reread - CLOCK_SKEW)]
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [late["recorded_at"]]
    marker = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    assert marker.reread == [NOW, NOW - timedelta(hours=72)]


# --- A longer look-back never sends a point again --------------------------------------------

def test_a_point_shared_long_ago_isnt_sent_again_when_the_look_back_grows():
    shared = point(NOW - timedelta(days=2), NOW - timedelta(days=2))
    marker = advance(advance(None, [shared], NOW - timedelta(days=2)), [point(NOW, NOW)], NOW)
    marker = note_read(marker, NOW, NOW - timedelta(hours=12), full_reread=True)
    run_at = NOW + timedelta(minutes=5)
    marker = note_read(marker, run_at, NOW - SHORT_OVERLAP, full_reread=False)
    assert not is_new(shared, marker, full_reread=True)


def test_a_point_shared_long_ago_isnt_sent_again_by_a_marker_from_before_this_change():
    shared = point(NOW - timedelta(days=2), NOW - timedelta(days=2))
    marker = Marker(since=NOW, advanced_at=NOW, created_since=NOW,
                    short_reads=[[NOW, NOW - timedelta(hours=12)], [NOW + timedelta(minutes=5), NOW]])
    assert not is_new(shared, marker, full_reread=True)


def test_a_late_point_older_than_the_last_window_is_sent_once_it_arrives():
    marker = note_read(advance(None, [point(NOW, NOW)], NOW), NOW, NOW - timedelta(hours=12), full_reread=True)
    run_at = NOW + timedelta(minutes=5)
    fresh = point(run_at, run_at)
    late = point(NOW - timedelta(days=2), NOW + timedelta(minutes=2))
    marker = note_read(advance(marker, [fresh], run_at), run_at, NOW - SHORT_OVERLAP, full_reread=False)
    assert is_new(late, marker, full_reread=True)


@pytest.mark.asyncio
async def test_growing_the_look_back_sends_only_new_arrivals(setting):
    state, source, dest = setting
    last_reread = NOW - timedelta(hours=1)
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(
        since=NOW, advanced_at=NOW, created_since=NOW,
        short_reads=[[last_reread, NOW - timedelta(hours=13)], [NOW - timedelta(minutes=5), NOW - timedelta(minutes=10)]],
        reread=[last_reread, NOW - timedelta(hours=13)]))
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    shared = make_observation("src-1", (NOW - timedelta(days=2)).isoformat(),
                              created_at=(NOW - timedelta(days=2)).isoformat())
    late = make_observation("src-1", (NOW - timedelta(days=2, hours=1)).isoformat(),
                            created_at=(NOW - timedelta(minutes=30)).isoformat())
    source.observations = {"s1": [late, shared]}
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=72))  # was 12
    await share(source, dest, state, settings, NOW)
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=72), None)]  # whole window
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [late["recorded_at"]]
