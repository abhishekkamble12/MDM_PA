#!/usr/bin/env python3
"""Stream every CSV member, normalize station IDs, standardize to headerless TSV, and hash-sample 1%."""
import csv
import hashlib
import io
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


def clean(s):
    return (s or '').strip().replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')


def parse(s):
    return datetime.fromisoformat(s).replace(tzinfo=TZ)


def normalize_station_id(sid):
    """Canonicalize trailing-zero-truncated decimal station IDs (e.g., '6948.1' -> '6948.10') as strings."""
    if TRUNCATED_DEC_RE.fullmatch(sid):
        return sid + '0'
    return sid


def main():
    for folder in ('data/full', 'data/sample', 'results'):
        Path(folder).mkdir(parents=True, exist_ok=True)

    # Track normalized station IDs for the audit file
    audit = defaultdict(lambda: {'canonical': '', 'names': Counter(), 'start_cnt': 0, 'end_cnt': 0})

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

                        orig_start, orig_end = v[3], v[5]
                        norm_start = normalize_station_id(orig_start)
                        norm_end = normalize_station_id(orig_end)

                        if norm_start != orig_start:
                            counts['normalized_start_ids'] += 1
                            rec = audit[orig_start]
                            rec['canonical'] = norm_start
                            if v[4]:
                                rec['names'][v[4]] += 1
                            rec['start_cnt'] += 1

                        if norm_end != orig_end:
                            counts['normalized_end_ids'] += 1
                            rec = audit[orig_end]
                            rec['canonical'] = norm_end
                            if v[6]:
                                rec['names'][v[6]] += 1
                            rec['end_cnt'] += 1

                        v[3], v[5] = norm_start, norm_end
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

    audit_path = Path('results/station_normalization_audit.tsv')
    with open(audit_path, 'w', encoding='utf-8', newline='') as af:
        af.write('original_id\tcanonical_id\tstation_name\tstart_records\tend_records\ttotal_records\tvalidation_criteria\n')
        for orig_id in sorted(audit):
            rec = audit[orig_id]
            top_name = rec['names'].most_common(1)[0][0] if rec['names'] else ''
            total = rec['start_cnt'] + rec['end_cnt']
            af.write(f"{orig_id}\t{rec['canonical']}\t{top_name}\t{rec['start_cnt']}\t{rec['end_cnt']}\t{total}\ttrailing_zero_string_pad_same_station\n")
    print(f'Wrote {len(audit)} normalized station IDs to {audit_path}', flush=True)


if __name__ == '__main__':
    main()
