"""FS-R0 close-time order planner, synthetic QA only until independent admission.
No network, no broker, no historical fetch, no actual fill or return claim.
Input must already be the full cooled B02 candidate list; this module does not
recompute B02, cooldown, corporate actions or feature/data provenance.
"""
from decimal import Decimal
import unittest
import json
from h520_fs_r0_shadow_journal import D, CODE, limit_price, fee, quantity, balance

def median(xs):
    z=sorted(xs)
    if not z:raise ValueError('empty median')
    n=len(z)
    return z[n//2] if n%2 else (z[n//2-1]+z[n//2])/2

def rank_rows(rows):
    normalized=[];seen=set()
    for row in rows:
        code=row['code']
        if not CODE.fullmatch(code) or code in seen:raise ValueError('invalid/duplicate code')
        seen.add(code)
        q={'code':code}
        for k in ('turn20','amount20','raw_close'):
            q[k]=D(row[k])
        if q['turn20']<4 or q['amount20']<=0 or q['raw_close']<=0:raise ValueError('invalid B02 feature')
        for k in ('room60','atr_rel','shallow_depth'):
            q[k]=None if row.get(k) is None else D(row[k])
        if q['atr_rel'] is not None and q['atr_rel']<0:raise ValueError('invalid ATR')
        normalized.append(q)
    if not normalized:return {'F60':[],'SHALLOW':[]}
    tm=median([r['turn20'] for r in normalized])
    high=[r for r in normalized if r['turn20']>=tm and r['room60'] is not None]
    rm=median([r['room60'] for r in high]) if len(high)>=2 else None
    f=[r for r in high if rm is not None and r['room60']<rm]
    # Parent conditional ATR sort is not certified for NaN: fail closed rather than invent a rank.
    if any(r['atr_rel'] is None for r in f):raise ValueError('F60 ATR unavailable')
    f.sort(key=lambda r:(-r['atr_rel'],-r['turn20'],-r['amount20'],r['code']))
    s=sorted(normalized,key=lambda r:(r['shallow_depth'] is None,r['shallow_depth'] if r['shallow_depth'] is not None else D(0),-r['turn20'],-r['amount20'],r['code']))
    return {'F60':f,'SHALLOW':s}

def synthetic_plan(snapshot,book):
    # Explicitly refuse real input, even if a caller claims admission.
    if snapshot.get('scope')!='SYNTHETIC_FIXTURE_ONLY' or snapshot.get('cooled_b02_complete') is not True:
        raise ValueError('only complete synthetic fixtures; real admission not implemented')
    rows=snapshot['rows']
    lists=rank_rows(rows)
    for name in ('F60','SHALLOW'):
        if book[name]['held'] is not True and book[name]['held'] is not False:raise ValueError('held flag')
        if not book[name]['held'] and D(book[name]['position_mark'])!=0:raise ValueError('empty sleeve has position value')
        if book[name]['held'] and D(book[name]['position_mark'])<=0:raise ValueError('held mark required')
    f,s=book['F60'],book['SHALLOW']
    d=balance(f['cash'],s['cash'],f['position_mark'],s['position_mark'],f['held'],s['held'])
    cash={'F60':D(f['cash'])+d,'SHALLOW':D(s['cash'])-d}
    before=sum(D(x['cash'])+D(x['position_mark']) for x in (f,s))
    assert sum(cash.values())+D(f['position_mark'])+D(s['position_mark'])==before
    out={}
    for name,ranked in lists.items():
        order=None;skips=0
        if book[name]['held']:
            status='OCCUPIED_NO_ORDER'
        else:
            status='EMPTY_POOL' if not ranked else 'NO_AFFORDABLE_CANDIDATE'
            for j,r in enumerate(ranked,1):
                cap=limit_price(r['raw_close'])
                qty=quantity(cash[name],cap)
                if not qty:
                    skips+=1
                    continue
                reserve=cap*qty+fee(cap*qty,'buy')
                assert reserve<=cash[name]
                order={'code':r['code'],'rank':j,'qty':qty,'raw_close':str(r['raw_close']),'limit':str(cap),'reserve':str(reserve),'budget':str(cash[name])}
                status='SYNTHETIC_PLAN_ONLY'
                break
        out[name]={'cash_after_transfer':str(cash[name]),'ranked_codes':[r['code'] for r in ranked],'unaffordable_before_order':skips,'status':status,'order':order}
    return {'scope':'SYNTHETIC_ONLY','formal_prospective_credit':False,'live_orders':False,'simulated_fills':False,'combined_equity_before_plan':str(before),'transfer_to_F60':str(d),'sleeves':out}

def row(i,turn,room,atr,depth,close=10,amount=100):
    return {'code':f'sh.60{i:04d}','turn20':turn,'room60':room,'atr_rel':atr,'shallow_depth':depth,'raw_close':close,'amount20':amount}
def fixture(rows):
    return {'scope':'SYNTHETIC_FIXTURE_ONLY','cooled_b02_complete':True,'rows':rows}
def empty_book(f=10000,s=10000):
    return {'F60':{'cash':f,'position_mark':0,'held':False},'SHALLOW':{'cash':s,'position_mark':0,'held':False}}

class QA(unittest.TestCase):
    def test_common_pool(self):
        x=fixture([row(1,8,.1,.03,.3),row(2,8,.2,.09,.1),row(3,4,.01,.2,.2)])
        z=synthetic_plan(x,empty_book())['sleeves']
        self.assertEqual(z['F60']['order']['code'],'sh.600001')
        self.assertEqual(z['SHALLOW']['order']['code'],'sh.600002')
        self.assertEqual(z['F60']['order']['qty'],900)
    def test_room_tie(self):
        z=synthetic_plan(fixture([row(1,8,.2,.03,.1),row(2,8,.2,.09,.2),row(3,4,.01,.2,.3)]),empty_book())
        self.assertEqual(z['sleeves']['F60']['status'],'EMPTY_POOL')
    def test_same_stock_allowed(self):
        z=synthetic_plan(fixture([row(1,8,.1,.03,.01),row(2,8,.2,.09,.2),row(3,4,.01,.2,.3)]),empty_book())
        self.assertEqual(z['sleeves']['F60']['order']['code'],z['sleeves']['SHALLOW']['order']['code'])
    def test_unaffordable_skip(self):
        z=synthetic_plan(fixture([row(1,8,.1,.03,.01,300),row(2,8,.2,.09,.2),row(3,4,.01,.2,.3)]),empty_book())
        self.assertEqual(z['sleeves']['F60']['status'],'NO_AFFORDABLE_CANDIDATE')
        self.assertEqual(z['sleeves']['SHALLOW']['order']['rank'],2)
    def test_missing_last(self):
        z=rank_rows([row(1,8,.1,.03,None),row(2,8,.2,.09,.2)])
        self.assertEqual(z['SHALLOW'][0]['code'],'sh.600002')
    def test_cash_transfer_and_occupied(self):
        b=empty_book(12000,1000);b['SHALLOW'].update(held=True,position_mark=7000)
        z=synthetic_plan(fixture([row(1,8,.1,.03,.01),row(2,8,.2,.09,.2),row(3,4,.01,.2,.3)]),b)
        self.assertEqual(D(z['transfer_to_F60']),D(-2000))
        self.assertEqual(z['sleeves']['SHALLOW']['status'],'OCCUPIED_NO_ORDER')
        self.assertEqual(z['sleeves']['F60']['order']['qty'],900)
    def test_no_forced_sales(self):
        b=empty_book(0,1000);b['F60'].update(held=True,position_mark=15000)
        z=synthetic_plan(fixture([row(1,8,.1,.03,.01),row(2,8,.2,.09,.2)]),b)
        self.assertEqual(D(z['transfer_to_F60']),D(0))
    def test_reject_scope(self):
        with self.assertRaises(ValueError):synthetic_plan({'scope':'REAL','cooled_b02_complete':True,'rows':[]},empty_book())
        with self.assertRaises(ValueError):synthetic_plan({'scope':'SYNTHETIC_FIXTURE_ONLY','cooled_b02_complete':False,'rows':[]},empty_book())
    def test_missing_F_atr_blocks(self):
        with self.assertRaises(ValueError):rank_rows([row(1,8,.1,None,.1),row(2,8,.2,.09,.2)])
    def test_duplicate(self):
        r=row(1,8,.1,.03,.1)
        with self.assertRaises(ValueError):rank_rows([r,r])

if __name__=='__main__':
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(QA))
    raise SystemExit(0 if result.wasSuccessful() else 1)
