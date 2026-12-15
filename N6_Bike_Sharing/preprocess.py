#!/usr/bin/env python3
"""Stream every CSV member, perform evidence-based station ID normalization, standardize to headerless TSV, and hash-sample 1%."""
import csv
import hashlib
import io
import math
import re
import zipfile
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

MONTHS = ('202401', '202402', '202403')
TZ = ZoneInfo('America/New_York')
FIELDS = (
    'ride_id', 'started_at', 'ended_at',
    'start_station_id', 'start_station_name',
    'end_station_id', 'end_station_name', 'member_casual'
)
TRUNCATED_DEC_RE = re.compile(r'^\d+\.\d$')
MAX_DISTANCE_METERS = 150.0


def clean(s):
    return (s or '').strip().replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')


def parse(s):
    return datetime.fromisoformat(s).replace(tzinfo=TZ)


def haversine_m(lat1, lon1, lat2, lon2):
    """Return great-circle distance in meters between two (lat, lon) points."""
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def build_station_mapping():
    """First pass: collect station names and mean coordinates to confirm trailing-zero ID pairs."""
    stats = defaultdict(lambda: {'names': Counter(), 'lat_sum': 0.0, 'lng_sum': 0.0, 'coord_n': 0, 'start_cnt': 0, 'end_cnt': 0})

    for month in MONTHS:
        archive = Path('data/zips') / f'{month}-citibike-tripdata.zip'
        with zipfile.ZipFile(archive) as z:
            for info in z.infolist():
                if not info.filename.lower().endswith('.csv') or '__MACOSX' in info.filename or Path(info.filename).name.startswith('._'):
                    continue
                with z.open(info) as src:
                    reader = csv.DictReader(io.TextIOWrapper(src, encoding='utf-8-sig', newline=''))
                    reader.fieldnames = [x.strip().lower().replace(' ', '_') for x in reader.fieldnames]
                    for row in reader:
                        for prefix in ('start', 'end'):
                            sid = clean(row.get(f'{prefix}_station_id'))
                            if not sid:
                                continue
                            st = stats[sid]
                            st[f'{prefix}_cnt'] += 1
                            sname = clean(row.get(f'{prefix}_station_name'))
                            if sname:
                                st['names'][sname] += 1
                            lat_s, lng_s = row.get(f'{prefix}_lat'), row.get(f'{prefix}_lng')
                            if lat_s and lng_s:
                                try:
                                    lat_v, lng_v = float(lat_s), float(lng_s)
                                    if math.isfinite(lat_v) and math.isfinite(lng_v) and 39.0 <= lat_v <= 42.0 and -75.5 <= lng_v <= -72.5:
                                        st['lat_sum'] += lat_v
                                        st['lng_sum'] += lng_v
                                        st['coord_n'] += 1
                                except ValueError:
                                    pass

    mapping = {}
    audit_rows = []
    for sid in sorted(stats):
        if not TRUNCATED_DEC_RE.fullmatch(sid):
            continue
        cand = sid + '0'
        src_st = stats[sid]
        src_name = src_st['names'].most_common(1)[0][0] if src_st['names'] else ''
        src_lat = src_st['lat_sum'] / src_st['coord_n'] if src_st['coord_n'] else None
        src_lng = src_st['lng_sum'] / src_st['coord_n'] if src_st['coord_n'] else None
        affected = src_st['start_cnt'] + src_st['end_cnt']

        if cand not in stats:
            audit_rows.append((sid, sid, src_name, f'{src_lat:.6f},{src_lng:.6f}' if src_lat else '', 'N/A', affected, 'UNRESOLVED_NO_CANDIDATE'))
            continue

        dst_st = stats[cand]
        dst_name = dst_st['names'].most_common(1)[0][0] if dst_st['names'] else ''
        dst_lat = dst_st['lat_sum'] / dst_st['coord_n'] if dst_st['coord_n'] else None
        dst_lng = dst_st['lng_sum'] / dst_st['coord_n'] if dst_st['coord_n'] else None

        dist_m = haversine_m(src_lat, src_lng, dst_lat, dst_lng) if (src_lat is not None and dst_lat is not None) else None
        same_name = (src_name == dst_name) and bool(src_name)
        within_tol = (dist_m is not None and dist_m <= MAX_DISTANCE_METERS)

        if same_name and within_tol:
            mapping[sid] = cand
            decision = 'MERGED_CONFIRMED'
        else:
            decision = 'AMBIGUOUS_PRESERVED'

        coord_ev = f'({src_lat:.5f},{src_lng:.5f}) vs ({dst_lat:.5f},{dst_lng:.5f})' if dist_m is not None else 'MISSING_COORDS'
        dist_str = f'{dist_m:.2f}m' if dist_m is not None else 'N/A'
        audit_rows.append((sid, mapping.get(sid, sid), src_name, coord_ev, dist_str, affected, decision))

    return mapping, audit_rows


def main():
    for folder in ('data/full', 'data/sample', 'results'):
        Path(folder).mkdir(parents=True, exist_ok=True)

    mapping, audit_rows = build_station_mapping()

    audit_path = Path('results/station_normalization_audit.tsv')
    with open(audit_path, 'w', encoding='utf-8', newline='') as af:
        af.write('original_id\tcanonical_id\tstation_name\tcoordinate_evidence\tdistance\taffected_records\tmapping_decision\n')
        for row in audit_rows:
            af.write('\t'.join(map(str, row)) + '\n')

    merged_cnt = sum(1 for r in audit_rows if r[6] == 'MERGED_CONFIRMED')
    unresolved_cnt = sum(1 for r in audit_rows if r[6] != 'MERGED_CONFIRMED')
    print(f'Station audit: {merged_cnt} MERGED_CONFIRMED, {unresolved_cnt} unresolved/ambiguous -> {audit_path}', flush=True)

    for month in MONTHS:
        archive = Path('data/zips') / f'{month}-citibike-tripdata.zip'
        counts = Counter()
        with zipfile.ZipFile(archive) as z, \
             open(f'data/full/{month}.tsv', 'w', encoding='utf-8') as full, \
             open(f'data/sample/{month}.tsv', 'w', encoding='utf-8') as sample:
            for info in z.infolist():
                if not info.filename.lower().endswith('.csv') or '__MACOSX' in info.filename or Path(info.filename).name.startswith('._'):
                    continue
                with z.open(info) as src:
                    reader = csv.DictReader(io.TextIOWrapper(src, encoding='utf-8-sig', newline=''))
                    reader.fieldnames = [x.strip().lower().replace(' ', '_') for x in reader.fieldnames]
                    missing = set(FIELDS) - set(reader.fieldnames)
                    if missing:
                        raise ValueError(f'{info.filename}: missing {missing}')
                    for row in reader:
                        counts['source'] += 1
                        v = [clean(row[k]) for k in FIELDS]
                        try:
                            a, b = parse(v[1]), parse(v[2])
                            assert v[0] and v[7].lower() in ('member', 'casual')
                        except (ValueError, AssertionError, OverflowError):
                            counts['rejected_schema'] += 1
                            continue

                        if v[3] in mapping:
                            v[3] = mapping[v[3]]
                            counts['normalized_start_ids'] += 1
                        if v[5] in mapping:
                            v[5] = mapping[v[5]]
                            counts['normalized_end_ids'] += 1

                        v[1] = a.strftime('%Y-%m-%d %H:%M:%S')
                        v[2] = b.strftime('%Y-%m-%d %H:%M:%S')
                        v[7] = v[7].lower()
                        # Epoch milliseconds retain fractional seconds and handle the spring DST change.
                        line = '\t'.join(v + [str(round(a.timestamp() * 1000)), str(round(b.timestamp() * 1000)), a.strftime('%Y-%m')]) + '\n'
                        full.write(line)
                        counts['full'] += 1
                        if int.from_bytes(hashlib.blake2b(v[0].encode(), digest_size=8).digest(), 'big') % 100 == 0:
                            sample.write(line)
                            counts['sample'] += 1
        print(month, dict(counts), flush=True)


if __name__ == '__main__':
    main()
