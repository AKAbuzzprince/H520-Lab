"""FIR-TICK-01: class balanced strict reconstruction, frozen gate."""
import json
from pathlib import Path
import numpy as np

def blockmetrics(r):
    c=r['counts'];b=c.get('buy_n',0);s=c.get('sell_n',0)
    if not b or not s:return None
    bn=c.get('buy_up',0);sn=c.get('sell_down',0)
    classified=sum(c.get('pred_'+x+'_n',0) for x in ('up','down'))
    return dict(period=r['period'],n=b+s,buy_n=b,sell_n=s,buy_correct=bn/b,sell_correct=sn/s,balanced_accuracy=.5*(bn/b+sn/s),
        coverage=classified/(b+s),flat_or_ambiguous=(b+s-classified)/(b+s),conditional_accuracy=(bn+sn)/classified if classified else None,
        days_with_both_signs=r['days_with_both_signs'])

def evaluate(rows):
    metrics=[blockmetrics(r) for r in rows if r['status']=='BLOCK_COMPLETE']
    b=[r for r in metrics if r is not None and r['days_with_both_signs']>=2 and r['buy_n']>=100 and r['sell_n']>=100]
    mean=lambda v:float(np.mean(v)) if v else None
    d=[r['balanced_accuracy'] for r in b];n=sum(r['n'] for r in b)
    eq=mean(d);weighted=float(np.average(d,weights=[r['n'] for r in b])) if n else None
    loo=min(mean(d[:i]+d[i+1:]) for i in range(len(d))) if len(d)>1 else None
    buy=mean([r['buy_correct'] for r in b]);sell=mean([r['sell_correct'] for r in b])
    good=sum(z>=.55 for z in d)
    support={'all_blocks_complete':len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows),'eligible_ge8':len(b)>=8,
        'years_ge3':len({r['period'][:4] for r in b})>=3,'nonzero_truth_windows_ge6000':n>=6000}
    direction={'blocks_ge75pct_strict_accuracy_ge55pct':bool(d and good/len(d)>=.75),
        'equal_block_ge55pct':eq is not None and eq>=.55,'weighted_ge55pct':weighted is not None and weighted>=.55,
        'worst_leave_one_out_ge55pct':loo is not None and loo>=.55,'both_class_recalls_gt50pct':buy is not None and sell is not None and buy>.5 and sell>.5}
    return {'status':'SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_MEASUREMENT_ONLY' if all(direction.values()) else 'NOT_QUALIFIED_MEASUREMENT',
        'support_gates':support,'measurement_gates':direction,'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),
        'eligible_blocks':len(b),'eligible_windows':n,'blocks_at_or_above_55pct':good,'equal_block_balanced_accuracy':eq,'weighted_block_balanced_accuracy':weighted,
        'worst_loo_balanced_accuracy':loo,'equal_block_buy_recall':buy,'equal_block_sell_recall':sell,
        'equal_block_coverage':mean([r['coverage'] for r in b]),'equal_block_conditional_accuracy':mean([r['conditional_accuracy'] for r in b if r['conditional_accuracy'] is not None]),
        'eligible_periods':[r['period'] for r in b],'block_metrics':metrics,'estimated_flow_from_unsigned_ticks':True,'external_unsigned_tick_feed_validated':False,'alpha_validated':False,'raw_persisted':False}

def selftest():
    def fixture(a):
        return [dict(period=f'{y}-{m}',status='BLOCK_COMPLETE',qa_pass_days=3,days_with_both_signs=3,counts={'buy_n':300,'sell_n':300,'buy_up':a,'sell_down':a,'pred_up_n':300,'pred_down_n':300}) for y in range(2023,2027) for m in ('JAN','APR','JUL')]
    assert evaluate(fixture(180))['status']=='PASS_MEASUREMENT_ONLY'
    assert evaluate(fixture(150))['status']=='NOT_QUALIFIED_MEASUREMENT'
    assert evaluate(fixture(180)[:7])['status']=='SUPPORT_INSUFFICIENT'
    assert evaluate([])['status']=='SUPPORT_INSUFFICIENT'
if __name__=='__main__':
    selftest();rows=[]
    for y in range(2023,2027):
        for m in ('JAN','APR','JUL'):
            b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
            if p.exists():
                r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
    gate=evaluate(rows)
    Path('evidence').mkdir(exist_ok=True)
    Path('evidence/gate.json').write_text(json.dumps(dict(gate,block_results=rows),indent=2,allow_nan=False))
    print('FIR_TICK_01_GATE',json.dumps(gate,allow_nan=False),flush=True)
