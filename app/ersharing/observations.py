"""Subject-track filters, payloads and markers (spec §8). Pure functions."""
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, Iterator, List, Optional

from .modes import ObservationSettings
from .state import Marker
from .timeutil import parse_dt

MAX_BATCH = 200
# Re-read this far behind each marker so points that reach the source late
# (recorded earlier, uploaded later) are still found; is_new() drops repeats.
OVERLAP = timedelta(hours=12)  # how far before its marker a subject is re-read, once an hour (the default)
SHORT_OVERLAP = timedelta(minutes=5)  # how far before its marker it is read in the runs in between
CLOCK_SKEW = timedelta(minutes=2)  # leeway between the site's created_at and the runner's clock
MAX_SHORT_READS = 24  # short reads remembered between full re-reads; older ones are dropped


def has_valid_location(obs: dict) -> bool:
    location = obs.get("location") or {}
    lat, lon = location.get("latitude"), location.get("longitude")
    if lat is None or lon is None:
        return False
    if not (-180 <= lon <= 180 and -90 <= lat <= 90):
        return False
    return not (lat == 0 and lon == 0)


@dataclass(frozen=True)
class Assignment:
    source_id: str
    lower: datetime
    upper: Optional[datetime]
    # EarthRanger sends the range's bounds, normally "[)": the end is the moment the
    # device moved on, so a point recorded then belongs to the next assignment.
    lower_inclusive: bool = True
    upper_inclusive: bool = True

    def covers(self, recorded: datetime) -> bool:
        lower_inclusive = getattr(self, "lower_inclusive", True)
        upper_inclusive = getattr(self, "upper_inclusive", True)
        after_start = self.lower <= recorded if lower_inclusive else self.lower < recorded
        if self.upper is None:
            return after_start
        before_end = recorded <= self.upper if upper_inclusive else recorded < self.upper
        return after_start and before_end


def _id(value) -> str:
    return str(value.get("id")) if isinstance(value, dict) else str(value)


def parse_assignments(raw: List[dict]) -> Dict[str, List[Assignment]]:
    out: Dict[str, List[Assignment]] = {}
    for item in raw or []:
        rng = item.get("assigned_range") or {}
        if not rng.get("lower"):
            continue
        bounds = rng.get("bounds") or "[]"
        out.setdefault(_id(item["subject"]), []).append(Assignment(
            source_id=_id(item["source"]),
            lower=parse_dt(rng["lower"]),
            upper=parse_dt(rng["upper"]) if rng.get("upper") else None,
            lower_inclusive=bounds[:1] != "(",
            upper_inclusive=bounds[-1:] != ")",
        ))
    return out


def in_assignment(obs: dict, assignments: List[Assignment]) -> bool:
    recorded, source = parse_dt(obs["recorded_at"]), str(obs.get("source"))
    return any(a.source_id == source and Assignment.covers(a, recorded) for a in assignments)


def is_new(obs: dict, marker: Optional[Marker], full_reread: bool = False) -> bool:
    if marker is None or parse_dt(obs["recorded_at"]) > marker.since:
        return True
    created = obs.get("created_at")
    if created is None or marker.created_since is None:
        return True  # can't tell; ER's sharing endpoint drops duplicates
    created = parse_dt(created)
    if created > marker.created_since:
        return True
    return full_reread and missed_by_short_read(parse_dt(obs["recorded_at"]), created, marker)


def missed_by_short_read(recorded: datetime, created: datetime, marker: Marker) -> bool:
    """True when the first short read after the point was posted started after the point's
    recorded time, so it never saw the point, though it moved created_since past it.
    A point recorded before the last full re-read's window that reached the source before
    that re-read ran is never missed: it was shared back then, or it came in too late for
    the window of the time. So a longer look-back never sends it again."""
    if marker.reread:
        reread_at, covered_from = marker.reread
        if recorded < covered_from and created < reread_at - CLOCK_SKEW:
            return False
    elif recorded < marker.since - OVERLAP:
        return False  # a marker from before re-reads were noted: the window was 12 hours
    for run_at, read_from in marker.short_reads:
        if run_at > created + CLOCK_SKEW:
            return recorded < read_from
    return False


def note_read(marker: Marker, now: datetime, read_from: datetime, full_reread: bool) -> Marker:
    """Remember a short read's start until the next full re-read, which checks it. A full
    re-read starts the list with its own read, so a point it already saw (posted before
    it ran) isn't counted as missed by the short reads after it."""
    if full_reread:
        return marker.copy(update={"short_reads": [[now, read_from]], "reread": [now, read_from]})
    return marker.copy(update={"short_reads": (marker.short_reads + [[now, read_from]])[-MAX_SHORT_READS:]})


def read_start(markers: List[Optional[Marker]], fallback: datetime, overlap: timedelta = OVERLAP) -> datetime:
    starts = [m.since - overlap for m in markers if m is not None]
    if not markers or any(m is None for m in markers):
        starts.append(fallback)
    return min(starts)


def arrived_since(markers: List[Optional[Marker]], read_from: datetime) -> Optional[datetime]:
    """Where a full re-read can start on arrival (created_at) time. The last full re-read of
    every destination already saw the points that reached the source before it ran, back to
    where it started reading, so only points that arrived since then are fetched. None, and
    the whole window is read, when a destination has no full re-read yet or this read reaches
    further back than its last one (a new destination, or a longer look-back)."""
    if not markers or any(m is None or not m.reread for m in markers):
        return None
    if any(read_from < m.reread[1] for m in markers):
        return None
    return min(m.reread[0] for m in markers) - CLOCK_SKEW


def advance(marker: Optional[Marker], batch: List[dict], now: datetime, keep_created: bool = False) -> Marker:
    """keep_created holds the created_at watermark, for a batch sent while later batches of the
    same window are still to go: late points in them must still count as new if one fails."""
    recorded = max(parse_dt(o["recorded_at"]) for o in batch)
    created = [] if keep_created else [parse_dt(o["created_at"]) for o in batch if o.get("created_at")]
    if marker is not None:
        recorded = max(recorded, marker.since)
        if marker.created_since:
            created.append(marker.created_since)
    created_since = max(created) if created else None
    moved = marker is None or recorded != marker.since or created_since != marker.created_since
    return Marker(since=recorded, created_since=created_since,
                  advanced_at=now if moved else marker.advanced_at,
                  short_reads=marker.short_reads if marker is not None else [],
                  reread=marker.reread if marker is not None else [])


def build_payload(subject: dict, obs: dict, s: ObservationSettings, source_additional: Dict[str, dict]) -> dict:
    payload = {
        "subject_id": str(subject["id"]),
        "manufacturer_id": obs.get("source"),  # the source device's UUID, as v1
        "subject_name": subject.get("name"),
        "subject_subtype": subject.get("subject_subtype"),
        "subject_type": subject.get("subject_type"),
        "recorded_at": obs["recorded_at"],
        "location": {"lat": obs["location"]["latitude"], "lon": obs["location"]["longitude"]},
        "additional": dict(obs.get("observation_details") or {}),
    }
    if s.destination_subject_group:
        payload["subject_groups"] = [s.destination_subject_group]
    if s.subject_additional:
        payload["subject_additional"] = subject.get("additional") or {}
        payload["source_additional"] = source_additional.get(str(obs.get("source")), {})
    return payload


def add_lineage(payload: dict, fingerprint: str) -> dict:
    lineage = list(payload["additional"].get("sharing_lineage") or [])
    payload["additional"]["sharing_lineage"] = lineage + [fingerprint]
    return payload


def passed_through(obs: dict, host: str) -> bool:
    """The point's sharing history already lists `host`, so sending it there would
    bounce it back to a site it came from (two sites sharing with each other)."""
    lineage = (obs.get("observation_details") or {}).get("sharing_lineage") or []
    stamp = f"site:{host}#"
    return any(isinstance(entry, str) and entry.lower().startswith(stamp) for entry in lineage)


def batches(items: list, size: int = MAX_BATCH) -> Iterator[list]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


def point_batches(points: List[dict], size: int = MAX_BATCH) -> Iterator[List[dict]]:
    """Batches of points sorted by recorded_at that never split points recorded at the same
    moment, so a later batch that fails can't hold a point the marker already counts as sent."""
    batch: List[dict] = []
    for point in points:
        if len(batch) >= size and parse_dt(point["recorded_at"]) != parse_dt(batch[-1]["recorded_at"]):
            yield batch
            batch = []
        batch.append(point)
    if batch:
        yield batch
