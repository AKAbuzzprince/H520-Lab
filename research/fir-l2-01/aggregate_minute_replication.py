"""FIR-PERSIST-02 frozen out-of-sample one-minute signal recurrence gate."""
import json
from pathlib import Path
import numpy as np

def evaluate(rows):
    b=[r for r in rows if r['status']=='BLOCK_COMPLETE' and r['days_with_both_signs']>=3 and r['buy_n']>=100 and r['sell_n']>=100 and r['equal_day_delta'] is not None]
    n=[r['buy_n']+r['sell_n'] for r in b]
    d=[r['equal_day_delta'] for r in b]
    avg=lambda x: float(np.mean(x)) if len(x) else None
    total=sum(n)
    weighted=float(np.average(d,weights=n)) if total else None
    equal=avg(d)
    loo=min(avg(d[:i]+d[i+1:]) for i in range(len(d))) if len(d)>1 else None
    pos=sum(x>0 for x in d)
    support={'all_12_blocks_complete':len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows),
             'eligible_ge8':len(b)>=8,'years_ge3':len({r['period'][:4] for r in b})>=3,'adjacent_windows_ge8000':total>=8000}
    direction={'positive_blocks_ge75pct':bool(d and pos/len(d)>=.75),'equal_block_positive':equal is not None and equal>0,
               'weighted_positive':weighted is not None and weighted>0,'worst_loo_positive':loo is not None and loo>0}
    return {'status':'SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_MECHANISM_ONLY' if all(direction.values()) else 'NOT_QUALIFIED_DIRECTION',
    'support_gates':support,'direction_gates':direction,'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),
    'eligible_blocks':len(b),'eligible_adjacent_windows':total,'positive_blocks':pos,'equal_block_delta':equal,
    'count_weighted_block_delta':weighted,'worst_leave_one_out_delta':loo,
    'equal_block_buy_follow_mean':avg([r['equal_day_buy_mean'] for r in b]),
    'equal_block_sell_follow_mean':avg([r['equal_day_sell_mean'] for r in b]),
    'admitted_periods':[r['period'] for r in b],'alpha_validated':False,'raw_persisted':False}

def selftest():
    def fixture(s):
        return [dict(period=f'{y}-{m}',status='BLOCK_COMPLETE',qa_pass_days=5,days_with_both_signs=5,buy_n=400,sell_n=400,equal_day_delta=s*.2,equal_day_buy_mean=s*.1,equal_day_sell_mean=-s*.1) for y in range(2023,2027) for m in ('MAR','JUN','SEP')]
    assert evaluate(fixture(1))['status']=='PASS_MECHANISM_ONLY'
    assert evaluate(fixture(-1))['status']=='NOT_QUALIFIED_DIRECTION'
    assert evaluate(fixture(1)[:3])['status']=='SUPPORT_INSUFFICIENT'
    assert evaluate([])['status']=='SUPPORT_INSUFFICIENT'
if __name__=='__main__':
    selftest()
    rows=[]
    for y in range(2023,2027):
        for m in ('MAR','JUN','SEP'):
            b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
            if p.exists():
                r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
    gate=evaluate(rows)
    Path('evidence').mkdir(exist_ok=True)
    Path('evidence/gate.json').write_text(json.dumps(dict(gate,block_results=rows),indent=2,allow_nan=False))
    print('FIR_PERSIST_02_GATE',json.dumps(gate,allow_nan=False),flush=True)
