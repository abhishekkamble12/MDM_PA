#!/usr/bin/env python3
"""Stream every CSV member, standardize to headerless TSV and hash-sample 1%."""
import csv, hashlib, io, sys, zipfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from collections import Counter
MONTHS=('202401','202402','202403')
TZ=ZoneInfo('America/New_York')
FIELDS=('ride_id','started_at','ended_at','start_station_id','start_station_name','end_station_id','end_station_name','member_casual')
def clean(s): return (s or '').strip().replace('\t',' ').replace('\n',' ').replace('\r',' ')
def parse(s): return datetime.fromisoformat(s).replace(tzinfo=TZ)
for folder in ('data/full','data/sample'): Path(folder).mkdir(parents=True,exist_ok=True)
for month in MONTHS:
    archive=Path('data/zips')/f'{month}-citibike-tripdata.zip'
    counts=Counter()
    with zipfile.ZipFile(archive) as z, open(f'data/full/{month}.tsv','w',encoding='utf-8') as full, open(f'data/sample/{month}.tsv','w',encoding='utf-8') as sample:
        for info in z.infolist():
            if not info.filename.lower().endswith('.csv') or '__MACOSX' in info.filename or Path(info.filename).name.startswith('._'): continue
            with z.open(info) as src:
                reader=csv.DictReader(io.TextIOWrapper(src,encoding='utf-8-sig',newline=''))
                reader.fieldnames=[x.strip().lower().replace(' ','_') for x in reader.fieldnames]
                missing=set(FIELDS)-set(reader.fieldnames)
                if missing: raise ValueError(f'{info.filename}: missing {missing}')
                for row in reader:
                    counts['source']+=1
                    v=[clean(row[k]) for k in FIELDS]
                    try:
                        a,b=parse(v[1]),parse(v[2]); assert v[0] and v[7].lower() in ('member','casual')
                    except (ValueError,AssertionError,OverflowError): counts['rejected_schema']+=1; continue
                    v[1]=a.strftime('%Y-%m-%d %H:%M:%S'); v[2]=b.strftime('%Y-%m-%d %H:%M:%S'); v[7]=v[7].lower()
                    # Epoch milliseconds retain fractional seconds and handle the spring DST change.
                    line='\t'.join(v+[str(round(a.timestamp()*1000)),str(round(b.timestamp()*1000)),a.strftime('%Y-%m')])+'\n'
                    full.write(line); counts['full']+=1
                    if int.from_bytes(hashlib.blake2b(v[0].encode(),digest_size=8).digest(),'big')%100==0:
                        sample.write(line); counts['sample']+=1
    print(month,dict(counts),flush=True)
