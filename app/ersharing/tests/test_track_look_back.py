"""How far back the hourly re-read looks for late track points, without sending a point twice."""
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from app.actions.configurations import SyncObservationsConfig
from app.ersharing.modes import compatibility_overrides, observation_settings
from app.ersharing.observations import Assignment, advance, is_new, note_read, SHORT_OVERLAP
from app.ersharing.reporting import DestinationReport
from app.ersharing.state import OBSERVATIONS_ACTION, Marker, ShareState
from app.ersharing.er_site import ERSite, ReadCutShort
from app.ersharing.sync_observations import LOOK_BACK_TOO_LONG, _share_subject
from app.ersharing.tests.fakes import FakeSite, InMemoryStateManager, make_observation
from app.services.errors import IntegrationBadResponseError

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


# --- Late points within the look-back ---------------------------------------------------------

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
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=72))]
    # It found nothing, but is noted, so the resend guard knows what it covered.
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



def test_a_marker_from_before_this_change_still_sends_a_late_point_that_arrived_after_its_last_reread():
    # The last 12-hour re-read ran at NOW; a point recorded 2 days ago arrived at NOW+2min, and the
    # NOW+5min short read moved created_since past it without seeing it. The first 72-hour re-read sends it.
    late = point(NOW - timedelta(days=2), NOW + timedelta(minutes=2))
    marker = Marker(since=NOW + timedelta(minutes=4), advanced_at=NOW, created_since=NOW + timedelta(minutes=4),
                    short_reads=[[NOW, NOW - timedelta(hours=12)], [NOW + timedelta(minutes=5), NOW - timedelta(minutes=5)]])
    assert is_new(late, marker, full_reread=True)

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
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=72))]
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [late["recorded_at"]]


@pytest.mark.asyncio
async def test_points_that_join_the_track_late_are_shared(setting):
    # 11:58 a collar is assigned to the subject from 10:00. Its points, recorded 10:30-11:50
    # and uploaded long before, only now show in the subject's track.
    state, source, dest = setting
    at = lambda h, m=0: datetime(2026, 10, 2, h, m, tzinfo=timezone.utc)
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(
        since=at(10), created_since=at(10, 1), advanced_at=at(10, 5),
        short_reads=[[at(11), at(10) - timedelta(hours=12)], [at(11, 55), at(9, 55)]],
        reread=[at(11), at(10) - timedelta(hours=12)]))
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 10 ** 6)
    times = [at(10, 30) + timedelta(minutes=10 * i) for i in range(9)]
    source.observations = {"s1": [make_observation("src-1", t.isoformat(),
                                                   created_at=(t + timedelta(seconds=30)).isoformat()) for t in times]}
    settings = observation_settings(SOURCE_URL, config())
    await share(source, dest, state, settings, at(12))  # the first run after the change is the hourly re-read
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [t.isoformat() for t in times]


def test_the_last_rereads_entry_stays_when_short_reads_pile_up():
    reread_at = NOW - timedelta(hours=3)
    shared = point(NOW - timedelta(days=10), NOW - timedelta(days=10))
    marker = note_read(advance(None, [shared, point(reread_at, reread_at)], reread_at),
                       reread_at, reread_at - timedelta(days=30), full_reread=True)
    for i in range(1, 31):
        run_at = reread_at + timedelta(minutes=5 * i)
        marker = note_read(marker, run_at, reread_at - SHORT_OVERLAP, full_reread=False)
    assert len(marker.short_reads) == 24
    assert marker.short_reads[0] == [reread_at, reread_at - timedelta(days=30)]
    assert not is_new(shared, marker, full_reread=True)
    # A point that arrived after that re-read and that no short read could see is still found.
    late = point(NOW - timedelta(days=10), reread_at + timedelta(minutes=3))
    assert is_new(late, marker, full_reread=True)


def test_a_late_point_posted_between_piled_up_short_reads_is_still_found():
    # Re-reads keep running out of time, so short reads pile up and the oldest are dropped.
    reread_at = NOW - timedelta(days=1)
    marker = note_read(advance(None, [point(reread_at, reread_at)], reread_at),
                       reread_at, reread_at - timedelta(days=30), full_reread=True)
    for i in range(1, 12 * 20):
        run_at = reread_at + timedelta(minutes=5 * i)
        read_from = marker.since - SHORT_OVERLAP
        new = [point(run_at - timedelta(minutes=1), run_at - timedelta(minutes=1))]
        marker = note_read(advance(marker, new, run_at), run_at, read_from, full_reread=False)
    assert len(marker.short_reads) == 24
    assert marker.short_reads[0][0] == reread_at
    # Recorded at 10:05 and posted at 10:20, between two reads that both missed it.
    late = point(reread_at + timedelta(minutes=5), reread_at + timedelta(minutes=20))
    assert is_new(late, marker, full_reread=True)


# --- A destination added to a running share ---------------------------------------------

@pytest.mark.asyncio
async def test_a_destination_added_later_starts_at_its_first_share_not_the_look_back(setting):
    state, source, old = setting
    new = FakeSite("https://sitec.pamdas.org")
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(
        since=NOW, advanced_at=NOW, created_since=NOW, reread=[NOW - timedelta(hours=1), NOW - timedelta(days=30)]))
    days_ago = make_observation("src-1", (NOW - timedelta(days=10)).isoformat(),
                                created_at=(NOW - timedelta(days=10)).isoformat())
    recent = make_observation("src-1", (NOW - timedelta(hours=3)).isoformat(),
                              created_at=(NOW - timedelta(hours=3)).isoformat())
    source.observations = {"s1": [days_ago, recent]}
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=720))
    reports = {"d1": DestinationReport("B", "Tracks"), "d2": DestinationReport("C", "Tracks")}
    await _share_subject(source, {"d1": old, "d2": new}, reports, {}, state, settings, None,
                         ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert source.calls_to("get_observations") == [("s1", NOW - timedelta(hours=720))]
    assert [p["recorded_at"] for _, batch in new.sharing_posts for p in batch] == [recent["recorded_at"]]
    assert old.sharing_posts == []


@pytest.mark.asyncio
async def test_a_destination_added_later_with_nothing_in_its_first_share_gets_no_marker(setting):
    state, source, old = setting
    new = FakeSite("https://sitec.pamdas.org")
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    source.observations = {"s1": [make_observation("src-1", (NOW - timedelta(days=10)).isoformat(),
                                                   created_at=(NOW - timedelta(days=10)).isoformat())]}
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=720))
    reports = {"d1": DestinationReport("B", "Tracks"), "d2": DestinationReport("C", "Tracks")}
    await _share_subject(source, {"d1": old, "d2": new}, reports, {}, state, settings, None,
                         ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert new.sharing_posts == []
    assert await state.get_marker(OBSERVATIONS_ACTION, "d2:subject:s1") is None


# --- The hourly re-read is tried again until it is done ---------------------------------

def source_failure():
    error = IntegrationBadResponseError("Source site sitea.pamdas.org: timed out", status_code=504)
    error.site_role = "source"
    return error


async def with_marker(state):
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    return observation_settings(SOURCE_URL, config(track_look_back_hours=72))


@pytest.mark.asyncio
async def test_a_reread_the_source_couldnt_return_is_tried_again_by_the_next_run(setting):
    state, source, dest = setting
    settings = await with_marker(state)
    source.failures["get_observations"] = lambda *args: source_failure() if len(source.calls) == 1 else None
    with pytest.raises(IntegrationBadResponseError):  # a source that is down stops the run
        await share(source, dest, state, settings, NOW)
    await share(source, dest, state, settings, NOW + timedelta(minutes=5))
    await share(source, dest, state, settings, NOW + timedelta(minutes=10))
    assert [start for _, start in source.calls_to("get_observations")] == [
        NOW - timedelta(hours=72), NOW - timedelta(hours=72), NOW - SHORT_OVERLAP]


@pytest.mark.asyncio
async def test_a_reread_the_destination_didnt_take_waits_for_the_next_hour(setting):
    state, source, dest = setting
    settings = await with_marker(state)
    late = make_observation("src-1", (NOW - timedelta(days=2)).isoformat(), created_at=(NOW + timedelta(minutes=1)).isoformat())
    source.observations = {"s1": [late]}
    down = IntegrationBadResponseError("Destination site siteb.pamdas.org: down", status_code=503)
    dest.failures["post_sharing_status"] = down
    await share(source, dest, state, settings, NOW + timedelta(minutes=2))
    del dest.failures["post_sharing_status"]
    await share(source, dest, state, settings, NOW + timedelta(minutes=7))
    # The next run reads from just before the marker, not the whole look-back again.
    assert [start for _, start in source.calls_to("get_observations")] == [
        NOW - timedelta(hours=72), NOW - SHORT_OVERLAP]
    assert dest.sharing_posts == []
    # An hour on, the re-read finds the point again, as its created_at was held.
    await state._manager.delete_state(state.integration_id, OBSERVATIONS_ACTION, source_id="once:reread:s1")
    await share(source, dest, state, settings, NOW + timedelta(minutes=62))
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [late["recorded_at"]]


@pytest.mark.asyncio
async def test_a_read_that_runs_out_of_time_is_picked_up_by_the_next_run(setting):
    state, source, dest = setting
    settings = await with_marker(state)
    source.failures["get_observations"] = ReadCutShort()
    report = DestinationReport("B", "Tracks")
    args = (source, {"d1": dest}, {"d1": report}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert await _share_subject(*args) is False
    assert not report.errors
    assert await state.is_due(OBSERVATIONS_ACTION, "reread:s1")


@pytest.mark.asyncio
async def test_a_look_back_too_long_to_read_in_a_whole_run_is_reported_and_left_for_an_hour(setting):
    state, source, dest = setting
    settings = await with_marker(state)
    source.failures["get_observations"] = ReadCutShort()
    report = DestinationReport("B", "Tracks")
    args = (source, {"d1": dest}, {"d1": report}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert await _share_subject(*args, fresh_run=True) is False
    assert list(report.errors) == [LOOK_BACK_TOO_LONG]
    # The next run reads from just before the marker, so the share moves on.
    del source.failures["get_observations"]
    assert await _share_subject(*args) is True
    assert source.calls_to("get_observations")[-1] == ("s1", NOW - SHORT_OVERLAP)


@pytest.mark.asyncio
async def test_a_paged_read_stops_between_pages_when_the_run_is_out_of_time():
    client = MagicMock()
    client._get = AsyncMock(return_value={"results": [{"id": "o1"}], "next": "https://sitea.pamdas.org/x?cursor=abc"})
    site = ERSite(client, SOURCE_URL, role="source")
    with pytest.raises(ReadCutShort):
        await site.get_observations("s1", NOW, give_up=lambda: True)
    assert client._get.await_count == 1


# --- Review round 3 -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_reread_cut_short_after_the_run_spent_its_time_elsewhere_isnt_reported(setting, monkeypatch):
    # The run's time went on loading the site before this subject: the read gets another run.
    import app.ersharing.sync_observations as so
    state, source, dest = setting
    settings = await with_marker(state)
    source.failures["get_observations"] = ReadCutShort()
    report = DestinationReport("B", "Tracks")
    deadline = so.time.monotonic() + 10  # far less than three quarters of the run left
    args = (source, {"d1": dest}, {"d1": report}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW, deadline)
    assert await _share_subject(*args, fresh_run=True) is False
    assert not report.errors
    assert await state.is_due(OBSERVATIONS_ACTION, "reread:s1")


@pytest.mark.asyncio
async def test_a_short_read_too_long_for_a_run_shares_what_was_read_and_carries_on(setting):
    state, source, dest = setting
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    await state.once_per(OBSERVATIONS_ACTION, "reread:s1", 3600)
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    settings = observation_settings(SOURCE_URL, config())
    times = [NOW + timedelta(minutes=m) for m in (1, 2, 2, 3)]
    points = [make_observation("src-1", t.isoformat(), created_at=t.isoformat()) for t in times]
    source.observations = {"s1": points}
    source.failures["get_observations"] = lambda *args: ReadCutShort(points[:3]) if len(source.calls) == 1 else None
    report = DestinationReport("B", "Tracks")
    args = (source, {"d1": dest}, {"d1": report}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW + timedelta(minutes=10))
    # The points read in full are shared; the ones at the last moment read wait for the next run.
    assert await _share_subject(*args, fresh_run=True) is False
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [points[0]["recorded_at"]]
    marker = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    assert marker.since == times[0]
    assert await _share_subject(*args, fresh_run=True) is True
    # created_since was held, so the overlap sends the first point again; the destination drops it.
    sent = [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch]
    assert sent == [points[0]["recorded_at"]] + [p["recorded_at"] for p in points]


@pytest.mark.asyncio
async def test_a_read_is_noted_when_it_ran_not_when_the_run_began(setting):
    import app.ersharing.sync_observations as so
    state, source, dest = setting
    settings = await with_marker(state)
    # Recorded two days ago, posted 2.5 minutes after the run began and before this re-read.
    arrived = make_observation("src-1", (NOW - timedelta(days=2)).isoformat(),
                               created_at=(NOW + timedelta(seconds=150)).isoformat())
    source.observations = {"s1": [arrived]}
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    await _share_subject(*args, run_began=so.time.monotonic() - 300)  # the read ran 5 minutes in
    marker = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    assert marker.reread[0] >= NOW + timedelta(minutes=5)
    assert len(dest.sharing_posts) == 1
    # The next short read starts after the point was recorded; the re-read already sent it.
    later = NOW + timedelta(minutes=10)
    marker = note_read(marker, later, marker.since - SHORT_OVERLAP, full_reread=False)
    assert not is_new(point(NOW - timedelta(days=2), NOW + timedelta(seconds=150)), marker, full_reread=True)


@pytest.mark.asyncio
async def test_a_destination_added_later_is_noted_from_its_first_share(setting):
    state, source, old = setting
    new = FakeSite("https://sitec.pamdas.org")
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    source.observations = {"s1": [make_observation("src-1", (NOW - timedelta(hours=1)).isoformat(),
                                                   created_at=(NOW - timedelta(hours=1)).isoformat())]}
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=720))
    reports = {"d1": DestinationReport("B", "Tracks"), "d2": DestinationReport("C", "Tracks")}
    await _share_subject(source, {"d1": old, "d2": new}, reports, {}, state, settings, None,
                         ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert (await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")).reread[1] == NOW - timedelta(hours=720)
    assert (await state.get_marker(OBSERVATIONS_ACTION, "d2:subject:s1")).reread[1] == NOW - timedelta(hours=12)


@pytest.mark.asyncio
async def test_a_reread_cut_short_again_as_the_first_of_a_run_is_reported(setting):
    import app.ersharing.sync_observations as so
    state, source, dest = setting
    settings = await with_marker(state)
    source.failures["get_observations"] = ReadCutShort()
    report = DestinationReport("B", "Tracks")
    args = (source, {"d1": dest}, {"d1": report}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW, so.time.monotonic() + 10)
    assert await _share_subject(*args, fresh_run=True) is False  # setup took most of this run
    assert not report.errors
    assert await _share_subject(*args, fresh_run=True) is False  # and of the next one too
    assert list(report.errors) == [LOOK_BACK_TOO_LONG]
    assert not await state.is_due(OBSERVATIONS_ACTION, "reread:s1")


@pytest.mark.asyncio
async def test_a_read_cut_short_at_the_deadline_still_sends_what_it_read(setting):
    import app.ersharing.sync_observations as so
    state, source, dest = setting
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    await state.once_per(OBSERVATIONS_ACTION, "reread:s1", 3600)
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    await state.set_value(OBSERVATIONS_ACTION, "cut-short:s1", "1")  # already retried as a run's first subject
    times = [NOW + timedelta(minutes=m) for m in (1, 2, 3)]
    points = [make_observation("src-1", t.isoformat(), created_at=t.isoformat()) for t in times]
    source.failures["get_observations"] = ReadCutShort(points)
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state,
            observation_settings(SOURCE_URL, config()), None, ASSIGNMENTS, SUBJECT,
            "site:sitea.pamdas.org#user:svc", NOW + timedelta(minutes=10), so.time.monotonic() - 1)
    assert await _share_subject(*args, fresh_run=True) is False
    assert [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch] == [p["recorded_at"] for p in points[:2]]


# --- Review round 4 -------------------------------------------------------------------------

def track(start, count, step=timedelta(minutes=1)):
    return [make_observation("src-1", (start + i * step).isoformat(), created_at=(start + i * step).isoformat())
            for i in range(count)]


@pytest.mark.asyncio
async def test_a_first_share_stopped_part_way_doesnt_send_the_look_back_next_run(setting, monkeypatch):
    import app.ersharing.sync_observations as so
    state, source, dest = setting
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    settings = observation_settings(SOURCE_URL, config(track_look_back_hours=720))
    old = track(NOW - timedelta(days=20), 5, timedelta(days=1))  # before the 12-hour first share
    recent = track(NOW - timedelta(hours=6), 300)  # two batches
    source.observations = {"s1": old + recent}
    deadline = so.time.monotonic() + 600
    real = so.time.monotonic
    def out_of_time(*args):  # the run's time runs out once the first batch is sent
        monkeypatch.setattr(so.time, "monotonic", lambda: deadline + 1)
    dest.failures["post_sharing_status"] = out_of_time
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW, deadline)
    assert await _share_subject(*args) is False
    first_batch = [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch]
    assert len(first_batch) == 200
    monkeypatch.setattr(so.time, "monotonic", real)
    del dest.failures["post_sharing_status"]
    args = args[:-1] + (so.time.monotonic() + 600,)
    assert await _share_subject(*args) is True
    sent = [p["recorded_at"] for _, batch in dest.sharing_posts for p in batch]
    assert sent == [p["recorded_at"] for p in recent]  # nothing before the first share, nothing twice


@pytest.mark.asyncio
async def test_a_late_point_in_the_unread_part_of_a_partial_read_stays_new(setting):
    state, source, ahead = setting
    lagging = FakeSite("https://sitec.pamdas.org")
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    lag = NOW - timedelta(hours=1)
    await state.set_marker(OBSERVATIONS_ACTION, "d2:subject:s1", Marker(since=lag, advanced_at=lag, created_since=lag))
    for key in ("reread:s1", "d1:details-check:s1", "d2:details-check:s1"):
        await state.once_per(OBSERVATIONS_ACTION, key, 3600)
    await state.set_value(OBSERVATIONS_ACTION, "cut-short:s1", "1")
    read = track(lag - timedelta(minutes=4), 20)
    for o in read:  # posted after D1's created_since
        o["created_at"] = (NOW + timedelta(minutes=5)).isoformat()
    source.failures["get_observations"] = ReadCutShort(read)
    reports = {"d1": DestinationReport("B", "Tracks"), "d2": DestinationReport("C", "Tracks")}
    await _share_subject(source, {"d1": ahead, "d2": lagging}, reports, {}, state,
                         observation_settings(SOURCE_URL, config()), None, ASSIGNMENTS, SUBJECT,
                         "site:sitea.pamdas.org#user:svc", NOW + timedelta(minutes=10), fresh_run=True)
    d1 = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    # Recorded after the part read and before D1's marker, posted before the newest point read.
    late = point(NOW - timedelta(minutes=30), NOW + timedelta(minutes=2))
    assert is_new(late, d1, full_reread=True)


def test_a_short_read_that_started_earlier_for_a_lagging_destination_loses_no_point():
    at = datetime(2026, 10, 2, 10, tzinfo=timezone.utc)
    marker = note_read(advance(None, [point(at, at)], at), at, at - timedelta(hours=12), full_reread=True)
    late = point(at - timedelta(minutes=10), at + timedelta(minutes=2))  # 09:50, posted 10:02
    marker = note_read(advance(marker, [point(at + timedelta(minutes=4), at + timedelta(minutes=4))], at),
                       at + timedelta(minutes=5), at - timedelta(minutes=5), full_reread=False)
    marker = note_read(marker, at + timedelta(minutes=10), at - timedelta(hours=1, minutes=5), full_reread=False)
    for i in range(3, 25):  # one read more than is remembered, so the 10:05 read is the first to go
        marker = note_read(marker, at + timedelta(minutes=5 * i), marker.since - SHORT_OVERLAP, full_reread=False)
    assert len(marker.short_reads) == 24
    assert is_new(late, marker, full_reread=True)


@pytest.mark.asyncio
async def test_the_retry_flag_is_cleared_once_the_first_subject_reads_in_full(setting):
    state, source, dest = setting
    settings = await with_marker(state)
    await state.set_value(OBSERVATIONS_ACTION, "cut-short:s1", "1")
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state, settings, None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW)
    assert await _share_subject(*args, fresh_run=True) is True
    assert await state.get_value(OBSERVATIONS_ACTION, "cut-short:s1") is None


@pytest.mark.asyncio
async def test_a_partial_read_that_gets_nowhere_is_reported_and_passed(setting):
    from app.ersharing.sync_observations import READ_TOO_LONG
    state, source, dest = setting
    await state.set_marker(OBSERVATIONS_ACTION, "d1:subject:s1", Marker(since=NOW, advanced_at=NOW, created_since=NOW))
    for key in ("reread:s1", "d1:details-check:s1"):
        await state.once_per(OBSERVATIONS_ACTION, key, 3600)
    await state.set_value(OBSERVATIONS_ACTION, "cut-short:s1", "1")
    source.failures["get_observations"] = ReadCutShort(track(NOW - timedelta(minutes=4), 3))  # all before the marker
    report = DestinationReport("B", "Tracks")
    args = (source, {"d1": dest}, {"d1": report}, {}, state, observation_settings(SOURCE_URL, config()), None,
            ASSIGNMENTS, SUBJECT, "site:sitea.pamdas.org#user:svc", NOW + timedelta(minutes=10))
    assert await _share_subject(*args, fresh_run=True) is True
    assert list(report.errors) == [READ_TOO_LONG]


# --- Review round 5 -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_first_share_cut_short_inside_one_moment_still_sends_the_rest_of_it(setting):
    state, source, dest = setting
    await state.once_per(OBSERVATIONS_ACTION, "d1:details-check:s1", 3600)
    await state.set_value(OBSERVATIONS_ACTION, "cut-short:s1", "1")  # already retried as a run's first subject
    moment = NOW - timedelta(hours=1)
    read = [make_observation("src-1", moment.isoformat(), created_at=(NOW - timedelta(hours=1, minutes=m)).isoformat())
            for m in (2, 1, 0)]  # the page read: all recorded at one moment, the newest posted at 11:00
    unread = make_observation("src-1", moment.isoformat(), created_at=(NOW - timedelta(hours=1, minutes=1, seconds=1)).isoformat())
    source.observations = {"s1": read + [unread]}
    source.failures["get_observations"] = lambda *args: ReadCutShort(read) if len(source.calls) == 1 else None
    args = (source, {"d1": dest}, {"d1": DestinationReport("B", "Tracks")}, {}, state,
            observation_settings(SOURCE_URL, config()), None, ASSIGNMENTS, SUBJECT,
            "site:sitea.pamdas.org#user:svc", NOW)
    await _share_subject(*args, fresh_run=True)
    assert len(dest.sharing_posts) == 1
    marker = await state.get_marker(OBSERVATIONS_ACTION, "d1:subject:s1")
    assert marker.since < moment
    # The next run reads the rest of that moment: the point posted earlier than the ones sent still goes.
    await _share_subject(*args[:-1], NOW + timedelta(minutes=5), fresh_run=True)
    sent = [p for _, batch in dest.sharing_posts[1:] for p in batch]
    assert len(sent) == 4
