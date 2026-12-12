#!/usr/bin/env python3
import sys
from collections import Counter
job=sys.argv[1]; counts=Counter()
for line in sys.stdin:
    r=line.rstrip('\n').split('\t')
    try:
        if len(r)!=11: raise ValueError()
        ms=int(r[9])-int(r[8]); hour=int(r[1][11:13])
        if not 60000<=ms<=86400000:
            counts['InvalidDuration']+=1; continue
        if job=='station':
            if not r[3]: counts['MissingStartStation']+=1; continue
            print(f'{r[3]}\t1')
        else: print(f'{hour:02d}|{r[7]}\t{ms},1')
        counts['Accepted']+=1
    except (ValueError,IndexError): counts['Malformed']+=1
for k,v in counts.items(): print(f'reporter:counter:N6,{k},{v}',file=sys.stderr)
