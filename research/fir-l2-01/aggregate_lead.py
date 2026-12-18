"""FIR-LEAD-01 frozen both-side conditional mechanism gates."""
import json
from pathlib import Path
import numpy as np
def evaluate(rows):
    all_complete=len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows)
    sides={}
    for s in ('-1','1'):
        admitted=[r for r in rows if r['status']=='BLOCK_COMPLETE' and r['by_side'][s]['n']>=5 and r['by_side'][s]['days_with_pairs']>=2]
        n=[r['by_side'][s]['n'] for r in admitted]
        d=[r['by_side'][s]['sum_delta']/k for r,k in zip(admitted,n)]
        total=sum(n)
        pooled=sum(r['by_side'][s]['sum_delta'] for r in admitted)/total if total else None
        mean=lambda v:float(np.mean(v)) if v else None
        equal=mean(d)
        loo=min(mean(d[:i]+d[i+1:]) for i in range(len(d))) if len(d)>1 else None
        pos=sum(z>0 for z in d)
        conf=mean([r['by_side'][s]['sum_thin']/k for r,k in zip(admitted,n)])
        init=mean([r['by_side'][s]['sum_thick']/k for r,k in zip(admitted,n)])
        support={'all_blocks_complete':all_complete,'admitted_ge8':len(admitted)>=8,'years_ge3':len({r['period'][:4] for r in admitted})>=3,'pairs_ge100':total>=100}
        direction={'positive_blocks_ge75pct':bool(d and pos/len(d)>=.75),'pooled_positive':pooled is not None and pooled>0,'equal_block_positive':equal is not None and equal>0,'loo_positive':loo is not None and loo>0,'absolute_thin_positive':conf is not None and conf>0}
        sides[s]={'support':support,'direction':direction,'eligible_blocks':len(admitted),'eligible_pairs':total,'positive_blocks':pos,'pooled_delta':pooled,'equal_block_delta':equal,'worst_loo':loo,'equal_block_thin_aligned_X':conf,'equal_block_thick_aligned_X':init,
                  'strict_pair_win_rate':sum(r['by_side'][s]['strict_wins'] for r in admitted)/total if total else None,
                  'mean_gross_ratio':sum(r['by_side'][s]['sum_gross_ratio'] for r in admitted)/total if total else None,
                  'mean_total_depth_ratio':sum(r['by_side'][s]['sum_total_depth_ratio'] for r in admitted)/total if total else None,
                  'mean_thin_relative_depth':sum(r['by_side'][s]['sum_thin_relative_depth'] for r in admitted)/total if total else None,
                  'mean_thick_relative_depth':sum(r['by_side'][s]['sum_thick_relative_depth'] for r in admitted)/total if total else None}
    support=all(all(v['support'].values()) for v in sides.values())
    direction=all(all(v['direction'].values()) for v in sides.values())
    return {'status':'SUPPORT_INSUFFICIENT' if not support else 'PASS_MECHANISM_ONLY' if direction else 'NOT_QUALIFIED_DIRECTION','by_side':sides,
            'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),'alpha_validated':False,'raw_persisted':False}

def selftest():
    def fixture(sign):
        return [dict(period=f'{y}-{m}',status='BLOCK_COMPLETE',qa_pass_days=5,by_side={s:dict(n=10,sum_delta=sign*2.,sum_thin=sign*3.,sum_thick=sign*1.,strict_wins=8,sum_gross_ratio=10.,sum_total_depth_ratio=10.,sum_thin_relative_depth=5.,sum_thick_relative_depth=20.,days_with_pairs=3) for s in ('-1','1')}) for y in range(2023,2027) for m in ('FEB','MAY','AUG')]
    assert evaluate(fixture(1))['status']=='PASS_MECHANISM_ONLY'
    assert evaluate(fixture(-1))['status']=='NOT_QUALIFIED_DIRECTION'
    assert evaluate(fixture(1)[:7])['status']=='SUPPORT_INSUFFICIENT'
    assert evaluate([])['status']=='SUPPORT_INSUFFICIENT'
    f=fixture(1)
    for r in f:r['by_side']['-1']['sum_thin']=-1.
    assert evaluate(f)['status']=='NOT_QUALIFIED_DIRECTION'

if __name__=='__main__':
    selftest()
    rows=[]
    for y in range(2023,2027):
        for m in ('FEB','MAY','AUG'):
            b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
            if p.exists():
                r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
    gate=evaluate(rows)
    Path('evidence').mkdir(exist_ok=True)
    Path('evidence/gate.json').write_text(json.dumps(dict(gate,block_results=rows),indent=2,allow_nan=False))
    print('FIR_LEAD_01_GATE',json.dumps(gate,allow_nan=False),flush=True)
