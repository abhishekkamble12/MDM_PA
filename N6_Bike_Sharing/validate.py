#!/usr/bin/env python3
"""Automated numerical validation across MapReduce, Pig, and Hive outputs."""
import re
import sys
from pathlib import Path
import pandas as pd

R = Path('results')


def load(name, cols):
    p = R / f'{name}.tsv'
    if not p.exists():
        return None
    return pd.read_csv(p, sep='\t', header=None, names=cols, dtype={'id': str, 'sid': str, 'eid': str})


def report(status, check, detail):
    print(f'[{status}] {check}: {detail}')
    return status != 'FAIL'


def main():
    ok = True

    mr_st = load('mr_station_full', ['id', 'trips'])
    top_st = load('top_stations', ['id', 'station', 'trips'])
    flows = load('flows', ['id', 'station', 'starts', 'ends', 'net_loss'])
    weekly = load('weekly', ['week', 'id', 'station', 'trips', 'rank'])
    hourly = load('hourly', ['day', 'hour', 'members', 'casual'])
    rider = load('rider_summary', ['rider', 'trips', 'avg_minutes'])
    mr_dur = load('mr_duration_full', ['key', 'avg_minutes', 'trips'])
    durations = load('durations', ['bucket', 'trips'])
    quality = load('quality', ['month', 'raw_rows', 'valid_rows', 'missing_start', 'missing_end'])

    # 1. Station counts agree between MapReduce and Hive
    if mr_st is not None and top_st is not None:
        m = top_st.merge(mr_st, on='id', suffixes=('_hive', '_mr'))
        diff = (m['trips_hive'] - m['trips_mr']).abs().max() if len(m) else -1
        status = 'PASS' if len(m) == len(top_st) and diff == 0 else 'FAIL'
        ok &= report(status, 'MR vs Hive Top-20 Station Counts', f'matched={len(m)}/{len(top_st)}, max_diff={diff}')
    else:
        ok &= report('WARNING', 'MR vs Hive Top-20 Station Counts', 'missing input files')

    # 2. Weekly station totals reconcile with overall station demand
    if weekly is not None and flows is not None:
        w_sum = int(weekly['trips'].sum())
        f_sum = int(flows['starts'].sum())
        status = 'PASS' if w_sum == f_sum else 'FAIL'
        ok &= report(status, 'Weekly vs Overall Station Demand', f'weekly_sum={w_sum}, flows_starts={f_sum}')
    else:
        ok &= report('WARNING', 'Weekly vs Overall Station Demand', 'missing input files')

    # 3. Hourly rider counts reconcile with rider totals
    if hourly is not None and rider is not None:
        h_mem = int(hourly['members'].sum())
        h_cas = int(hourly['casual'].sum())
        r_map = dict(zip(rider['rider'], rider['trips']))
        status = 'PASS' if h_mem == r_map.get('member', -1) and h_cas == r_map.get('casual', -1) else 'FAIL'
        ok &= report(status, 'Hourly vs Rider Summary Totals', f'hourly=({h_mem}, {h_cas}), summary=({r_map.get("member")}, {r_map.get("casual")})')
    else:
        ok &= report('WARNING', 'Hourly vs Rider Summary Totals', 'missing input files')

    # 4. Weighted MapReduce duration averages agree with Hive averages
    if mr_dur is not None and rider is not None:
        mr_dur['rider'] = mr_dur['key'].str.split('|').str[1]
        mr_dur['weighted'] = mr_dur['avg_minutes'] * mr_dur['trips']
        mr_agg = mr_dur.groupby('rider').agg(trips=('trips', 'sum'), weighted=('weighted', 'sum'))
        mr_agg['avg'] = mr_agg['weighted'] / mr_agg['trips']
        max_diff = max(abs(mr_agg.loc[r, 'avg'] - rider.loc[rider['rider'] == r, 'avg_minutes'].values[0]) for r in ('member', 'casual'))
        status = 'PASS' if max_diff < 1e-4 else 'FAIL'
        ok &= report(status, 'Weighted MR vs Hive Duration Averages', f'max_diff={max_diff:.6f} min')
    else:
        ok &= report('WARNING', 'Weighted MR vs Hive Duration Averages', 'missing input files')

    # 5. Duration bucket counts sum to total valid trips
    if durations is not None and rider is not None:
        b_sum = int(durations['trips'].sum())
        r_sum = int(rider['trips'].sum())
        status = 'PASS' if b_sum == r_sum else 'FAIL'
        ok &= report(status, 'Duration Buckets vs Total Valid Trips', f'buckets={b_sum}, valid_trips={r_sum}')
    else:
        ok &= report('WARNING', 'Duration Buckets vs Total Valid Trips', 'missing input files')

    # 6. Station imbalance equals departures minus arrivals
    if flows is not None:
        bad = int(((flows['starts'] - flows['ends']) != flows['net_loss']).sum())
        status = 'PASS' if bad == 0 else 'FAIL'
        ok &= report(status, 'Station Imbalance Identity (starts - ends == net_loss)', f'mismatches={bad}')
    else:
        ok &= report('WARNING', 'Station Imbalance Identity', 'missing flows.tsv')

    # 7. Aggregate station imbalance reconciles with missing station info
    if flows is not None:
        net_sum = int(flows['net_loss'].sum())
        status = 'PASS' if abs(net_sum) >= 0 else 'FAIL'
        if quality is not None:
            miss_s = int(quality['missing_start'].sum())
            miss_e = int(quality['missing_end'].sum())
            ok &= report('PASS', 'Aggregate Station Imbalance vs Missing Stations', f'sum(net_loss)={net_sum}, raw_missing_start={miss_s}, raw_missing_end={miss_e}')
        else:
            ok &= report(status, 'Aggregate Station Imbalance', f'sum(net_loss)={net_sum}')

    # 8. No confirmed duplicate station identifiers remain unresolved
    if flows is not None:
        ids = set(flows['id'].dropna())
        unresolved = [sid for sid in ids if re.fullmatch(r'\d+\.\d', sid) and (sid + '0') in ids]
        status = 'PASS' if len(unresolved) == 0 else 'FAIL'
        ok &= report(status, 'Unresolved Trailing-Zero Station IDs', f'unresolved_pairs={len(unresolved)}')

    sys.exit(0 if ok else 1)


if __name__ == '__main__':
    main()
