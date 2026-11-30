# Frigate Historical Playback (`vod_ts`) SQLite Query Fix

## Issue

Frigate historical playback (`/vod/<camera>/start/<start_ts>/end/<end_ts>/master.m3u8`) becomes **7–15+ seconds** per request once the `recordings` table in `/config/frigate.db` grows to millions of rows (observed at ~5.2M rows / ~740k rows per camera).

### Root Cause

In `/opt/frigate/frigate/api/media.py`, `vod_ts` queries `Recordings` using an `OR` across `start_time` and `end_time`:

```python
    recordings = (
        Recordings.select(
            Recordings.path,
            Recordings.duration,
            Recordings.end_time,
            Recordings.start_time,
        )
        .where(
            Recordings.start_time.between(start_ts, end_ts)
            | Recordings.end_time.between(start_ts, end_ts)
            | ((start_ts > Recordings.start_time) & (end_ts < Recordings.end_time))
        )
        .where(Recordings.camera == camera_name)
        .order_by(Recordings.start_time.asc())
        .iterator()
    )
```

Because of the `OR` condition, SQLite cannot perform a bounded range scan on `start_time`. `EXPLAIN QUERY PLAN` produces:

```text
SEARCH recordings USING INDEX recordings_api_recordings_summary (camera=?)
```

Every `/vod/` request therefore scans **all** rows for that camera in `recordings`.

## Fix

Frigate enforces `0 < duration < MAX_SEGMENT_DURATION` (`600` seconds, defined in `/opt/frigate/frigate/const.py` and checked in `/opt/frigate/frigate/record/maintainer.py`). Any recording overlapping `[start_ts, end_ts]` must satisfy:

- `start_time` between `start_ts - MAX_SEGMENT_DURATION` and `end_ts`
- `end_time >= start_ts`

Replacing the `.where(...)` clause in `vod_ts` with:

```python
        .where(
            Recordings.start_time.between(start_ts - MAX_SEGMENT_DURATION, end_ts)
            & (Recordings.end_time >= start_ts)
        )
```

allows SQLite to use a bounded index range scan:

```text
SEARCH recordings USING INDEX recordings_api_recordings_summary (camera=? AND start_time>? AND start_time<?)
```

In testing against a 5.2M-row `frigate.db`, this reduced the SQLite query from **7.61s** to **2.4ms** (~3,100x faster).

## Re-applying After a Frigate Upgrade

Container upgrades recreate `/opt/frigate/frigate/api/media.py`. Re-apply the patch with:

```bash
docker exec -i frigate python3 - << 'EOF'
path = "/opt/frigate/frigate/api/media.py"
with open(path, "r") as f:
    src = f.read()

old = """        .where(
            Recordings.start_time.between(start_ts, end_ts)
            | Recordings.end_time.between(start_ts, end_ts)
            | ((start_ts > Recordings.start_time) & (end_ts < Recordings.end_time))
        )"""

new = """        .where(
            Recordings.start_time.between(start_ts - MAX_SEGMENT_DURATION, end_ts)
            & (Recordings.end_time >= start_ts)
        )"""

if new in src:
    print("Already patched:", path)
else:
    assert old in src, "Target snippet not found in media.py — check Frigate version changes"
    with open(path + ".bak", "w") as f:
        f.write(src)
    with open(path, "w") as f:
        f.write(src.replace(old, new, 1))
    print("Patched:", path)
EOF

docker restart frigate
```

## Comparing Disk vs Database Recordings

Use [`scripts/check_frigate_recordings.py`](scripts/check_frigate_recordings.py) to check for orphaned files on disk or orphaned rows in `frigate.db`:

```bash
docker exec -i frigate python3 - < scripts/check_frigate_recordings.py
```
