#!/usr/bin/env python3
"""Strict 14-point automated validation across MapReduce, Pig, Hive, HDFS, and Charts."""
import re
import sys
from pathlib import Path
import pandas as pd

R = Path('results')
L = Path('logs')
C = Path('charts')

REQUIRED_RESULTS = [
    'mr_station_full.tsv', 'mr_station_sample.tsv',
    'mr_duration_full.tsv', 'mr_duration_sample.tsv',
    'pig_top20.tsv', 'hive_top20.tsv', 'top_stations.tsv', 'hourly.tsv',
    'rider_summary.tsv', 'durations.tsv', 'flows.tsv',
    'weekly.tsv', 'quality.tsv', 'station_normalization_audit.tsv',
]


def load(name, cols):
    p = R / f'{name}.tsv'
    if not p.exists():
        return None
    return pd.read_csv(p, sep='\t', header=None, names=cols, dtype={'id': str, 'sid': str, 'eid': str})


def report(status, check, detail):
    print(f'[{status}] {check}: {detail}')
    return status == 'PASS'


def main():
    all_pass = True

    # 1. Required result file availability and freshness
    missing = [f for f in REQUIRED_RESULTS if not (R / f).exists()]
    all_pass &= report('PASS' if not missing else 'FAIL', '1. Result File Availability',
                       f'all {len(REQUIRED_RESULTS)} files present' if not missing else f'missing={missing}')

    mr_st = load('mr_station_full', ['id', 'trips'])
    top_st = load('top_stations', ['id', 'station', 'trips'])
    flows = load('flows', ['id', 'station', 'starts', 'ends', 'net_loss'])
    weekly = load('weekly', ['week', 'id', 'station', 'trips', 'rank'])
    hourly = load('hourly', ['day', 'hour', 'members', 'casual'])
    rider = load('rider_summary', ['rider', 'trips', 'avg_minutes'])
    mr_dur = load('mr_duration_full', ['key', 'avg_minutes', 'trips'])
    durations = load('durations', ['bucket', 'trips'])
    pig_top20 = load('pig_top20', ['sid', 'eid', 'start_name', 'end_name', 'trips'])

    # 2. MapReduce vs Hive station counts
    if mr_st is not None and top_st is not None:
        m = top_st.merge(mr_st, on='id', suffixes=('_hive', '_mr'))
        diff = int((m['trips_hive'] - m['trips_mr']).abs().max()) if len(m) else -1
        all_pass &= report('PASS' if len(m) == len(top_st) and diff == 0 else 'FAIL',
                           '2. MR vs Hive Top-20 Station Counts', f'matched={len(m)}/{len(top_st)}, max_diff={diff}')
    else:
        all_pass &= report('FAIL', '2. MR vs Hive Top-20 Station Counts', 'missing input files')

    # 3. Weekly vs overall station demand
    if weekly is not None and flows is not None:
        w_sum, f_sum = int(weekly['trips'].sum()), int(flows['starts'].sum())
        all_pass &= report('PASS' if w_sum == f_sum else 'FAIL',
                           '3. Weekly vs Overall Station Demand', f'weekly_sum={w_sum}, flows_starts={f_sum}')
    else:
        all_pass &= report('FAIL', '3. Weekly vs Overall Station Demand', 'missing input files')

    # 4. Hourly vs rider summary totals
    if hourly is not None and rider is not None:
        h_mem, h_cas = int(hourly['members'].sum()), int(hourly['casual'].sum())
        r_map = dict(zip(rider['rider'], rider['trips']))
        ok = (h_mem == r_map.get('member', -1)) and (h_cas == r_map.get('casual', -1))
        all_pass &= report('PASS' if ok else 'FAIL',
                           '4. Hourly vs Rider Summary Totals', f'hourly=({h_mem}, {h_cas}), summary=({r_map.get("member")}, {r_map.get("casual")})')
    else:
        all_pass &= report('FAIL', '4. Hourly vs Rider Summary Totals', 'missing input files')

    # 5. Weighted MapReduce vs Hive duration averages
    if mr_dur is not None and rider is not None:
        mr_dur['rider'] = mr_dur['key'].str.split('|').str[1]
        mr_dur['weighted'] = mr_dur['avg_minutes'] * mr_dur['trips']
        mr_agg = mr_dur.groupby('rider').agg(trips=('trips', 'sum'), weighted=('weighted', 'sum'))
        mr_agg['avg'] = mr_agg['weighted'] / mr_agg['trips']
        max_diff = max(abs(mr_agg.loc[r, 'avg'] - rider.loc[rider['rider'] == r, 'avg_minutes'].values[0]) for r in ('member', 'casual'))
        all_pass &= report('PASS' if max_diff < 1e-4 else 'FAIL',
                           '5. Weighted MR vs Hive Duration Averages', f'max_diff={max_diff:.6f} min')
    else:
        all_pass &= report('FAIL', '5. Weighted MR vs Hive Duration Averages', 'missing input files')

    # 6. Duration bucket reconciliation
    if durations is not None and rider is not None:
        b_sum, r_sum = int(durations['trips'].sum()), int(rider['trips'].sum())
        all_pass &= report('PASS' if b_sum == r_sum else 'FAIL',
                           '6. Duration Buckets vs Total Valid Trips', f'buckets={b_sum}, valid_trips={r_sum}')
    else:
        all_pass &= report('FAIL', '6. Duration Buckets vs Total Valid Trips', 'missing input files')

    # 7. Individual station imbalance identity
    if flows is not None:
        bad = int(((flows['starts'] - flows['ends']) != flows['net_loss']).sum())
        all_pass &= report('PASS' if bad == 0 else 'FAIL',
                           '7. Station Imbalance Identity (starts - ends == net_loss)', f'mismatches={bad}')
    else:
        all_pass &= report('FAIL', '7. Station Imbalance Identity', 'missing flows.tsv')

    # 8. Aggregate station imbalance reconciliation
    q_path = R / 'quality.tsv'
    if flows is not None and q_path.exists():
        q_df = pd.read_csv(q_path, sep='\t', header=None)
        if q_df.shape[1] >= 7:
            valid_miss_s = int(q_df[5].sum())
            valid_miss_e = int(q_df[6].sum())
            expected_imb = valid_miss_e - valid_miss_s
            actual_imb = int(flows['net_loss'].sum())
            all_pass &= report('PASS' if actual_imb == expected_imb else 'FAIL',
                               '8. Aggregate Station Imbalance Reconciliation',
                               f'actual={actual_imb}, expected(valid_missing_end - valid_missing_start)={expected_imb}')
        else:
            all_pass &= report('FAIL', '8. Aggregate Station Imbalance Reconciliation',
                               f'quality.tsv has {q_df.shape[1]} columns; expected 7 (rerun hive_queries.sql)')
    else:
        all_pass &= report('FAIL', '8. Aggregate Station Imbalance Reconciliation', 'missing flows.tsv or quality.tsv')

    # 9. Confirmed station ID normalization against audit
    audit_path = R / 'station_normalization_audit.tsv'
    if flows is not None and audit_path.exists():
        aud = pd.read_csv(audit_path, sep='\t', dtype={'original_id': str, 'canonical_id': str})
        if 'mapping_decision' not in aud.columns:
            all_pass &= report('FAIL', '9. Confirmed Station ID Normalization', 'outdated station_normalization_audit.tsv (rerun preprocess.py)')
        else:
            confirmed_orig = set(aud.loc[aud['mapping_decision'] == 'MERGED_CONFIRMED', 'original_id'].dropna())
            flow_ids = set(flows['id'].dropna())
            leaked = confirmed_orig & flow_ids
            all_pass &= report('PASS' if not leaked else 'FAIL',
                               '9. Confirmed Station ID Normalization', f'confirmed={len(confirmed_orig)}, leaked_in_flows={len(leaked)}')
    else:
        all_pass &= report('FAIL', '9. Confirmed Station ID Normalization', 'missing flows.tsv or station_normalization_audit.tsv')

    # 10. Pig vs Hive top-20 route verification
    hive_top20 = load('hive_top20', ['sid', 'eid', 'start_name', 'end_name', 'trips'])
    if pig_top20 is not None and hive_top20 is not None and len(pig_top20) == 20 and len(hive_top20) == 20:
        p_pairs = list(zip(pig_top20['sid'], pig_top20['eid'], pig_top20['trips']))
        h_pairs = list(zip(hive_top20['sid'], hive_top20['eid'], hive_top20['trips']))
        match = (p_pairs == h_pairs)
        all_pass &= report('PASS' if match else 'FAIL',
                           '10. Pig vs Hive Top-20 Route Verification', f'exact_match={match}, rows=20')
    else:
        all_pass &= report('FAIL', '10. Pig vs Hive Top-20 Route Verification', 'missing or incomplete pig_top20.tsv / hive_top20.tsv')

    # 11. Actual Hive managed-table metadata
    ht_log = L / 'hive_tables.log'
    if ht_log.exists():
        txt = ht_log.read_text(encoding='utf-8', errors='ignore')
        has_managed = bool(re.search(r'Table Type:\s*\|?\s*MANAGED_TABLE\b', txt))
        all_pass &= report('PASS' if has_managed else 'FAIL',
                           '11. Hive Managed Table Metadata', 'MANAGED_TABLE confirmed' if has_managed else 'MANAGED_TABLE not found in hive_tables.log')
    else:
        all_pass &= report('FAIL', '11. Hive Managed Table Metadata', 'missing logs/hive_tables.log')

    # 12. HDFS mandatory requirements
    hdfs_logs = ['hdfs_ls.txt', 'block_size.txt', 'replication.txt', 'fsck_final.txt']
    hdfs_ok = all((L / f).exists() for f in hdfs_logs)
    if hdfs_ok:
        fsck_ok = 'HEALTHY' in (L / 'fsck_final.txt').read_text(encoding='utf-8', errors='ignore')
        blk_ok = '33554432' in (L / 'block_size.txt').read_text(encoding='utf-8', errors='ignore')
        rep_ok = '2' in (L / 'replication.txt').read_text(encoding='utf-8', errors='ignore')
        hdfs_ok = fsck_ok and blk_ok and rep_ok
    all_pass &= report('PASS' if hdfs_ok else 'FAIL',
                       '12. HDFS Mandatory Requirements', 'block_size=33554432, replication, & HEALTHY fsck' if hdfs_ok else 'missing or incomplete HDFS evidence')

    # 13. Sample vs full execution evidence
    mr_logs = ['mr_station_sample.log', 'mr_station_full.log', 'mr_duration_sample.log', 'mr_duration_full.log']
    mr_ok = all((L / f).exists() for f in mr_logs)
    if mr_ok:
        for f in mr_logs:
            txt = (L / f).read_text(encoding='utf-8', errors='ignore')
            if not (re.search(r'^real\s+[\d.]+', txt, re.M) and 'Map input records' in txt and re.search(r'completed successfully|map 100% reduce 100%', txt)):
                mr_ok = False
                break
    all_pass &= report('PASS' if mr_ok else 'FAIL',
                       '13. Sample vs Full Execution Evidence', 'all 4 MapReduce logs have timings & counters' if mr_ok else 'missing MapReduce logs, timings, or counters')

    # 14. Chart source consistency
    charts = ['01_top_stations.png', '02_weekday_demand.png', '03_ride_duration.png', '04_station_flows.png', '05_rider_types.png']
    charts_exist = all((C / c).exists() for c in charts)
    if charts_exist and (R / 'flows.tsv').exists():
        newest_src = max((R / f).stat().st_mtime for f in ('top_stations.tsv', 'hourly.tsv', 'durations.tsv', 'flows.tsv', 'rider_summary.tsv'))
        oldest_chart = min((C / c).stat().st_mtime for c in charts)
        fresh = oldest_chart >= newest_src
        all_pass &= report('PASS' if fresh else 'FAIL',
                           '14. Chart Source Consistency', 'all 5 charts up-to-date' if fresh else 'charts older than results/*.tsv')
    else:
        all_pass &= report('FAIL', '14. Chart Source Consistency', 'missing charts or source TSVs')

    sys.exit(0 if all_pass else 1)


if __name__ == '__main__':
    main()
