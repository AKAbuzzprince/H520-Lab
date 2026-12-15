"""FS-R0 synthetic lifecycle QA. Explicit execution gates; no market/broker API.
Not a live or prospective engine. Corporate actions/identity changes fail closed.
All price marks and fill gates in this module are synthetic fixtures.
"""
from copy import deepcopy
from decimal import Decimal
import unittest
from h520_fs_r0_shadow_journal import D, fee
from h520_fs_r0_order_plan import synthetic_plan, fixture, row, empty_book

NAMES=('F60','SHALLOW')
class Account:
    def __init__(self):
        self.k=0;self.phase='CLOSE';self.plan={};self.trades=[]
        self.books={n:{'cash':D(10000),'pos':None} for n in NAMES}
        self.nav=D(20000);self.fees=D(0);self.transfers=[]
    def equity(self):
        return sum(b['cash']+(b['pos']['mark'] if b['pos'] else D(0)) for b in self.books.values())
    def check(self):
        assert all(b['cash']>=0 and (not b['pos'] or b['pos']['qty']%100==0) for b in self.books.values())
        assert self.equity()>0
    def _sell(self,n,price,phase,reason):
        b=self.books[n];p=b['pos'];assert p and self.k>p['entry']
        v=D(price)*p['qty'];f=fee(v,'sell')
        assert v>0
        b['cash']+=v-f;self.fees+=f
        self.trades.append((self.k,n,phase,'SELL',p['code'],p['qty'],str(v),str(f),reason))
        b['pos']=None
    def close_plan(self,snapshot):
        if self.phase!='CLOSE':raise ValueError('must plan after close')
        if self.plan:raise ValueError('duplicate planning')
        before=self.equity()
        book={n:{'cash':b['cash'],'held':b['pos'] is not None,'position_mark':b['pos']['mark'] if b['pos'] else D(0)} for n,b in self.books.items()}
        z=synthetic_plan(snapshot,book)
        for n in NAMES:
            self.books[n]['cash']=D(z['sleeves'][n]['cash_after_transfer'])
            self.plan[n]=deepcopy(z['sleeves'][n]['order'])
        self.transfers.append((self.k,D(z['transfer_to_F60'])))
        assert self.equity()==before
        self.check()
        return deepcopy(z)
    def validate(self,quotes,phase):
        needed={b['pos']['code'] for b in self.books.values() if b['pos']}
        if phase=='OPEN':needed|={o['code'] for o in self.plan.values() if o}
        for c in needed:
            q=quotes[c]
            if q.get('scope')!='SYNTHETIC_ONLY' or q.get('identity_ok') is not True or q.get('factor_unchanged') is not True:
                raise ValueError('unsupported identity/corporate-action/input; halt before mutation')
            for key in (('buy_ok','sell_ok','risk_warning') if phase=='OPEN' else ('sell_ok','normal')):
                if type(q.get(key)) is not bool:raise ValueError('missing explicit gate')
            px=q.get('price')
            if px is None:
                if q['sell_ok'] or (phase=='OPEN' and q['buy_ok']) or (phase=='CLOSE' and q['normal']):raise ValueError('price unavailable')
            elif D(px)<=0:raise ValueError('invalid price')
    def open(self,quotes):
        if self.phase!='CLOSE' or set(self.plan)!=set(NAMES):raise ValueError('preceding close plan required')
        self.validate(quotes,'OPEN')
        self.k+=1;self.phase='OPEN'
        for n,b in self.books.items():
            p=b['pos']
            if p:
                q=quotes[p['code']]
                if q['risk_warning'] and not p['pending']:p['pending']='risk_warning'
                if p['pending'] and q['sell_ok']:
                    self._sell(n,q['price'],'open',p['pending'])
        for n in NAMES:
            o=self.plan[n]
            if not o:continue
            b=self.books[n];assert b['pos'] is None
            q=quotes[o['code']]
            if not q['buy_ok'] or D(q['price'])>D(o['limit']):continue
            px=D(q['price']);v=px*o['qty'];f=fee(v,'buy')
            assert v+f<=D(o['reserve']) and v+f<=b['cash']
            b['cash']-=v+f;self.fees+=f
            b['pos']={'code':o['code'],'qty':o['qty'],'entry':self.k,'signal':self.k-1,'entry_price':px,'mark':v,'cost':v+f,'pending':None}
            self.trades.append((self.k,n,'open','BUY',o['code'],o['qty'],str(v),str(f),'planned'))
        self.plan={};self.check()
    def close(self,quotes):
        if self.phase!='OPEN':raise ValueError('open first')
        self.validate(quotes,'CLOSE')
        for n,b in self.books.items():
            p=b['pos']
            if not p:continue
            q=quotes[p['code']]
            if q['price'] is not None:p['mark']=D(q['price'])*p['qty']
            if self.k>=p['signal']+5 and not p['pending']:
                if q['sell_ok'] and self.k>p['entry']:
                    self._sell(n,q['price'],'close','time5');continue
                p['pending']='time_delayed'
            if not p['pending'] and q['normal'] and D(q['price'])/p['entry_price']-1<=D('-.08'):
                p['pending']='stop'
        self.phase='CLOSE';self.nav=self.equity();self.check()
        return self.nav

def q(price=10,buy=True,sell=True,normal=True,risk=False,identity=True,factor=True):
    return dict(scope='SYNTHETIC_ONLY',price=price,buy_ok=buy,sell_ok=sell,normal=normal,risk_warning=risk,identity_ok=identity,factor_unchanged=factor)
A='sh.600001';B='sh.600002'
def pair():
    return fixture([row(1,8,.1,.03,.3),row(2,8,.2,.09,.1),row(3,4,.01,.2,.2)])
def same():
    return fixture([row(1,8,.1,.03,.01),row(2,8,.2,.09,.2)])
def quotes(a=10,b=10):return {A:q(a),B:q(b)}
def no_candidates():return fixture([])
class QA(unittest.TestCase):
    def enter(self):
        a=Account();a.close_plan(pair());a.open(quotes());return a
    def test_normal_fifth_close(self):
        a=self.enter();self.assertEqual(len(a.trades),2);a.close(quotes())
        for k in range(2,6):
            a.close_plan(no_candidates());a.open(quotes());a.close(quotes(11 if k==5 else 10,11 if k==5 else 10))
        self.assertEqual(a.k,5)
        self.assertEqual([t[:4] for t in a.trades if t[3]=='SELL'],[(5,'F60','close','SELL'),(5,'SHALLOW','close','SELL')])
        self.assertEqual(a.nav,D(21611))
    def test_stop_and_deferred_open(self):
        a=self.enter();a.close(quotes(9.2,10))
        self.assertEqual(a.books['F60']['pos']['pending'],'stop')
        a.close_plan(pair())
        a.open({A:q(8.9,buy=False,sell=False),B:q()})
        self.assertEqual(a.books['F60']['pos']['pending'],'stop')
        a.close(quotes(8.9,10));a.close_plan(pair())
        a.open(quotes(8.8,10))
        self.assertIsNone(a.books['F60']['pos'])
        self.assertEqual(a.trades[-1][:4],(3,'F60','open','SELL'))
    def test_no_same_open_refill(self):
        a=self.enter();a.close(quotes(9.1,10))
        z=a.close_plan(pair())
        self.assertTrue(all(z['sleeves'][n]['order'] is None for n in NAMES))
        a.open(quotes(9,10));a.close(quotes(9,10))
        self.assertIsNone(a.books['F60']['pos'])
        a.close_plan(pair())
        self.assertIsNotNone(a.plan['F60'])
    def test_blocked_entry_no_substitution(self):
        a=Account();a.close_plan(pair());a.open({A:q(11,buy=False),B:q()})
        self.assertIsNone(a.books['F60']['pos'])
        self.assertEqual(len(a.trades),1)
    def test_cap_block(self):
        a=Account();a.close_plan(pair());a.open(quotes(11.01,10))
        self.assertIsNone(a.books['F60']['pos'])
    def test_blocked_fifth_close(self):
        a=self.enter();a.close(quotes())
        for k in range(2,6):
            a.close_plan(no_candidates());a.open(quotes())
            a.close({A:q(9 if k==5 else 10,sell=k!=5),B:q()})
        self.assertEqual(a.books['F60']['pos']['pending'],'time_delayed')
        a.close_plan(no_candidates());a.open(quotes(8.9,10))
        self.assertIsNone(a.books['F60']['pos'])
    def test_same_stock(self):
        a=Account();a.close_plan(same());a.open({A:q()});a.close({A:q()})
        self.assertEqual(a.books['F60']['pos']['code'],a.books['SHALLOW']['pos']['code'])
        self.assertEqual(a.fees,D(90))
    def test_no_corp_guess(self):
        a=Account();a.close_plan(pair())
        with self.assertRaises(ValueError):a.open({A:q(factor=False),B:q()})
        self.assertEqual(a.k,0);self.assertEqual(a.equity(),D(20000));self.assertEqual(len(a.trades),0)
    def test_risk_warning(self):
        a=self.enter();a.close(quotes());a.close_plan(no_candidates())
        a.open({A:q(risk=True),B:q()})
        self.assertEqual(a.trades[-1][-1],'risk_warning')
    def test_missing_gate(self):
        a=Account();a.close_plan(pair());bad=q();del bad['sell_ok']
        with self.assertRaises(ValueError):a.open({A:bad,B:q()})
        self.assertEqual(a.k,0)
if __name__=='__main__':
    r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(QA))
    raise SystemExit(0 if r.wasSuccessful() else 1)
