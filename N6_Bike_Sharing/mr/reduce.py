#!/usr/bin/env python3
import sys
job,stage=sys.argv[1:3]; key=None; total=n=0
def emit():
    if key is None: return
    if job=='station': print(f'{key}\t{total}')
    elif stage=='combine': print(f'{key}\t{total},{n}')
    else: print(f'{key}\t{total/n/60000:.6f}\t{n}')
for line in sys.stdin:
    k,v=line.rstrip('\n').split('\t',1)
    if k!=key: emit(); key=k; total=n=0
    if job=='station': total+=int(v)
    else:
        a,b=map(int,v.split(',')); total+=a; n+=b
emit()
