"""Aggregate only; preregistered price gate. No raw prices or flows exported."""
import json
from pathlib import Path
blocks=[f'{y}-{m}' for y in range(2023,2027) for m in ['FEB','APR','AUG']]
rows=[]
for block in blocks:
    p=Path('evidence')/block/'summary.json'
    if p.exists():
        r=json.loads(p.read_text())
        assert r['period']==block and r['research_only'] and not r['raw_persisted']
        rows.append(r)
price=[(r['period'],r['price']) for r in rows if r['price']['n']>0]
n=sum(p['n'] for _,p in price)
positive=sum(p['sum_increment_bps']>0 for _,p in price)
years=len({b[:4] for b,p in price})
mean=sum(p['sum_increment_bps']/p['n'] for _,p in price)/len(price) if price else None
pooled=sum(p['sum_increment_bps'] for _,p in price)/n if n else None
pooled_aligned=sum(p['sum_aligned_bps'] for _,p in price)/n if n else None
pooled_control=sum(p['sum_control_bps'] for _,p in price)/n if n else None
sides={}
for side in ['1','-1']:
    ns=sum(p['by_side'][side]['n'] for _,p in price)
    sm=sum(p['by_side'][side]['sum_increment_bps'] for _,p in price)
    sa=sum(p['by_side'][side]['sum_aligned_bps'] for _,p in price)
    sides[side]={'n':ns,'increment_bps':sm/ns if ns else None,'aligned_bps':sa/ns if ns else None}
gates={'all_blocks_attempted':len(rows)==12,'events_ge24':n>=24,'blocks_ge6':len(price)>=6,'years_ge3':years>=3,'positive_blocks_ge75pct':bool(price) and positive/len(price)>=.75,'equal_block_mean_positive':mean is not None and mean>0,'both_sides_ge5_and_positive':all(v['n']>=5 and v['increment_bps']>0 and v['aligned_bps']>0 for v in sides.values()),'pooled_positive':pooled is not None and pooled>0 and pooled_aligned>0}
result={'status':'PASS_PRICE_RESPONSE_RESEARCH_GATE' if all(gates.values()) else 'NOT_QUALIFIED','gates':gates,'completed_blocks':len(rows),'planned_blocks':12,'qa_pass_days':sum(r['qa_pass_days'] for r in rows),'price_events':n,'evaluable_blocks':len(price),'positive_blocks':positive,'years':years,'equal_block_increment_bps':mean,'pooled_increment_bps':pooled,'pooled_aligned_bps':pooled_aligned,'pooled_control_bps':pooled_control,'by_side':sides,'block_results':[{'period':b, **p} for b,p in price],'alpha_validated':False,'tradable_signal':False,'raw_persisted':False}
Path('evidence/price_gate.json').write_text(json.dumps(result,indent=2))
print('FIR_L2_PRICE_GATE',json.dumps(result),flush=True)
