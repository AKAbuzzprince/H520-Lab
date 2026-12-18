import os,io,json,time,re
from urllib.parse import quote,urlparse,urljoin
import requests,pyarrow.parquet as pq,pyarrow.compute as pc
from datetime import datetime
REPO='venvoo/china-a-share-l2-level2-limit-order-book-tick-data'
REV='b7038bf903882e086f214ee3210af9a685d16e77'
DAY=None  # assigned only from the fixed historical eligibility calendar
token=os.environ.get('HF_TOKEN','')
def emit(tag,d):print(tag,json.dumps(d,ensure_ascii=False),flush=True)
if not token:
    emit('L2_AUTH_COMPLETE',{'status':'MISSING_SECRET','market_rows_read':0})
    raise SystemExit(1)
# No secret, raw payload, redirect URLs, request exception strings or market values in logs.
# Explicit allowlist for sending token: original Hugging Face domain only, no token to redirect hosts.
# Stream and reject ignored/mismatched ranges before reading a body.
budget={'bytes':0,'requests':0}
MAX_BYTES=768*1024**2;MAX_REQ=30000
class Gate(Exception):pass
class Remote(io.RawIOBase):
    def __init__(self,path,size):
        self.url='https://huggingface.co/datasets/'+REPO+'/resolve/'+REV+'/'+DAY+'/'+quote(path)
        self.size=size;self.pos=0;self.s=requests.Session();self.s.trust_env=False
    def readable(self):return True
    def seekable(self):return True
    def tell(self):return self.pos
    def seek(self,off,whence=0):
        p=off if whence==0 else self.pos+off if whence==1 else self.size+off
        if p<0:raise Gate('NEGATIVE_SEEK')
        self.pos=p;return p
    def read(self,n=-1):
        if n<0:raise Gate('UNBOUNDED_READ_DENIED')
        n=min(n,max(0,self.size-self.pos))
        if not n:return b''
        if n>32*1024**2 or budget['bytes']+n>MAX_BYTES:raise Gate('BYTE_BUDGET')
        start=self.pos;end=start+n-1;url=self.url
        for attempt in range(8):
            if budget['requests']>=MAX_REQ:raise Gate('REQUEST_BUDGET')
            budget['requests']+=1
            u=urlparse(url)
            if u.scheme!='https' or u.username or u.password:raise Gate('UNSAFE_REDIRECT')
            hdr={'Range':f'bytes={start}-{end}','Accept-Encoding':'identity'}
            if u.netloc=='huggingface.co':hdr['Authorization']='Bearer '+token
            with self.s.get(url,headers=hdr,allow_redirects=False,stream=True,timeout=(10,30)) as r:
                if r.status_code in (301,302,303,307,308):
                    url=urljoin(url,r.headers.get('Location',''))
                    continue
                if r.status_code!=206:raise Gate('HTTP_'+str(r.status_code))
                if r.headers.get('Content-Range')!=f'bytes {start}-{end}/{self.size}':raise Gate('CONTENT_RANGE_MISMATCH')
                if r.headers.get('Content-Encoding','identity')!='identity':raise Gate('ENCODING_MISMATCH')
                b=r.raw.read(n+1)
                budget['bytes']+=len(b)
                if len(b)!=n:raise Gate('SHORT_OR_LONG_READ')
                self.pos+=n;return b
        raise Gate('REDIRECT_LIMIT')
    def close(self):
        self.s.close();super().close()
def norm(v):
    if isinstance(v,bytes):v=v.decode('ascii')
    return str(v)
import numpy as np,pyarrow as pa
from collections import Counter
def arr(t,k):return np.asarray(t[k].to_pylist(),dtype=float)
def codes(t,k):
    # Only known simple code values, no arbitrary payload or identifiers in logs.
    return np.array([str(v) if v is not None and re.fullmatch(r'[A-Za-z0-9]{1,3}',str(v)) else 'OTHER_OR_NULL' for v in t[k].to_pylist()])
def tm(t):
    a=arr(t,'time')
    h=np.floor(a/10000000);m=np.floor(a/100000)%100;sec=np.floor(a/1000)%100
    ok=np.isfinite(a)&(a>=0)&(h<=23)&(m<60)&(sec<60)
    ms=h*3600000+m*60000+sec*1000+a%1000
    return ms,ok
def session(ms):
    return ((ms>=34200000)&(ms<41400000))|((ms>=46800000)&(ms<53820000))
def pos(x):return np.isfinite(x)&(x>0)&(x<1e12)
def ratio(a,b):return float(a/b) if np.isfinite(a) and np.isfinite(b) and b>0 else None
def fetch_sizes(day):
    assert re.fullmatch(r'\d{8}',day) and day<='20260924'
    u='https://huggingface.co/api/datasets/'+REPO+'/tree/'+REV+'/'+day
    # metadata only, bounded response; no token sent to third party.
    with requests.get(u,headers={'Authorization':'Bearer '+token},allow_redirects=False,stream=True,timeout=(10,30)) as res:
        if res.status_code!=200:raise Gate('TREE_HTTP_'+str(res.status_code))
        b=res.raw.read(262145)
        if len(b)>262144:raise Gate('TREE_OVERSIZE')
    a=json.loads(b)
    return {x['path'].split('/')[-1]:int(x['size']) for x in a if x.get('type')=='file' and x['path'].startswith(day+'/')}

import numpy as np, pyarrow as pa, csv, sys
from pathlib import Path
from flow_core_matched import minute_flow,selftest
import persistence_core as persist
persist.selftest()
import tick_core as tick
tick.selftest()
from collections import Counter
selftest()
def arr(t,k):return np.asarray(t[k].to_pylist(),dtype=float)
def codes(t,k):return np.array([str(v) if v is not None and re.fullmatch(r'[A-Za-z0-9]{1,3}',str(v)) else 'OTHER_OR_NULL' for v in t[k].to_pylist()])
def ids(t,k):
    if not pa.types.is_integer(t[k].type):raise Gate('NONINTEGER_ID')
    return t[k].to_pylist()
specs={'行情.parquet':['wind_code','date','time','cum_volume','cum_amount'],
       '逐笔成交.parquet':['wind_code','date','time','trade_id','trade_code','bs_flag','price','volume','ask_order_id','bid_order_id']}
def fetch_one(name,columns,size,sym):
    grouped=[]
    with Remote(name,size) as f:
        f.seek(-8,2)
        if f.read(8)[-4:]!=b'PAR1':raise Gate('INVALID_MAGIC')
        p=pq.ParquetFile(f,pre_buffer=False)
        if not set(columns)<=set(p.schema_arrow.names):raise Gate('MISSING_COLUMNS')
        ci=p.schema.names.index('wind_code')
        prefix=sym[:6];upper=f'{int(prefix)+1:06d}'
        for k in range(p.metadata.num_row_groups):
            st=p.metadata.row_group(k).column(ci).statistics
            if st is None or not st.has_min_max:raise Gate('UNINDEXED_ROW_GROUP')
            if not(norm(st.max)>=prefix and norm(st.min)<upper):continue
            tab=p.read_row_group(k,columns=columns,use_threads=False)
            v=tab.filter(pc.starts_with(tab['wind_code'],prefix))
            if v.num_rows:
                if not pc.all(pc.equal(pc.utf8_upper(v['wind_code']),sym)).as_py():raise Gate('SYMBOL_SUFFIX_MISMATCH')
                if not pc.all(pc.equal(v['date'],int(DAY))).as_py():raise Gate('DATE_MISMATCH')
                grouped.append(v)
    if not grouped:raise Gate('MISSING_SYMBOL')
    return pa.concat_tables(grouped)

from boundary import recon,mode as boundary_mode

def qa(sym,q,t):
    qm,qok=tm(q);ts,tok=tm(t)
    price=arr(t,'price');vol=arr(t,'volume')
    tc=codes(t,'trade_code');bs=codes(t,'bs_flag')
    potential=tok&pos(price)&pos(vol)&(tc!='C')
    legal=(tc=='0') if sym.endswith('SZ') else np.isin(tc,['OTHER_OR_NULL','0'])
    all_exec=potential&legal;good=all_exec&session(ts);signed=good&np.isin(bs,['B','S'])
    buy=ids(t,'bid_order_id');sell=ids(t,'ask_order_id');trade=ids(t,'trade_id')
    proxy=np.array(['B' if x is not None and y is not None and x>y>0 else 'S' if x is not None and y is not None and y>x>0 else '?' for x,y in zip(buy,sell)])
    coverage=ratio(signed.sum(),good.sum());agreement=ratio((signed&(proxy==bs)).sum(),signed.sum())
    cv=arr(q,'cum_volume');ca=arr(q,'cum_amount')
    final=np.flatnonzero(qok&(qm>=54000000)&(qm<54120000)&pos(cv)&pos(ca))
    vr=ar=None
    strict_vr=strict_ar=None
    mode="UNAVAILABLE"
    if len(final):
        k=final[np.argmax(qm[final])]
        vr=ratio(vol[all_exec].sum(),cv[k]);ar=ratio((price[all_exec]*vol[all_exec]/10000).sum(),ca[k])
        strict=all_exec&(ts<qm[k])
        strict_vr=ratio(vol[strict].sum(),cv[k]);strict_ar=ratio((price[strict]*vol[strict]/10000).sum(),ca[k])
        mode=boundary_mode(vr,ar,strict_vr,strict_ar,qm[k],int((all_exec&(ts>qm[k])).sum()),int((all_exec&(ts==qm[k])).sum()))
    fail=[]
    if not qok.all() or not tok.all():fail.append('INVALID_TIMESTAMP')
    if (potential&~legal).any():fail.append('UNVALIDATED_TRADE_CODE')
    if any(x is None for x in trade) or len(set(trade))!=len(trade):fail.append('TRADE_ID_MISSING_OR_DUPLICATED')
    if not (recon(vr,ar) or mode=='SNAPSHOT_STRICT_PREFIX'):fail.append('VOLUME_AMOUNT_RECON_FAIL')
    if coverage is None or coverage<.99:fail.append('DIRECTION_COVERAGE')
    if agreement is None or agreement<.99:fail.append('ORDER_ID_DISAGREEMENT')
    a=minute_flow(ts,price,vol,good,bs)
    bins=int(np.isfinite(a[:,0]).sum())
    if bins<214:fail.append('INSUFFICIENT_SIGNED_MINUTES')
    return (None if fail else a),{'status':'QA_FAIL' if fail else 'QA_PASS','failures':fail,'signed_minutes':bins,'quote_rows':q.num_rows,'trade_rows':t.num_rows,'direction_coverage':coverage,'order_id_agreement':agreement,'volume_ratio':vr,'amount_ratio':ar,'strict_prefix_volume_ratio':strict_vr,'strict_prefix_amount_ratio':strict_ar,'recon_mode':mode,'full_day_recon_pass':recon(vr,ar)}


import duckdb,hashlib
from xs_core import block_metrics,selftest as xs_selftest
xs_selftest()
period=sys.argv[1];assert re.fullmatch(r'202[3-6]-(MAR|JUN|SEP)',period)
manifest=list(csv.DictReader(open('plan/manifest.csv')))
selected=sorted([r for r in manifest if r['period']==period],key=lambda r:int(r['adv_order']))
assert len(selected)==12 and len({r['date'] for r in selected})==1 and len({r['code'] for r in selected})==12
assert sorted(int(r['quartile']) for r in selected)==[1]*3+[2]*3+[3]*3+[4]*3
MA=Path('MA/dev.parquet')
with MA.open('rb') as f:assert hashlib.file_digest(f,'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
con=duckdb.connect()
def daily_prices(r):
    ds=[r['date'],r['next_date'],r['exit_date']]
    assert ds==sorted(set(ds)) and ds[-1]<='2026-09-24'
    z=con.execute("select d,op,cl,pc,hi,lo,fac,ts,st from read_parquet(?) where code=? and d in (?,?,?) order by d",[str(MA),r['code'],*ds]).fetchall()
    if len(z)!=3 or [str(v[0])[:10] for v in z]!=ds:return None,'PRICE_DATE_MISSING'
    for row in z:
        _,op,cl,pc,hi,lo,fac,ts,st=row
        if not persist.price_row((op,cl,hi,lo,fac,ts,st)) or pc is None or not np.isfinite(pc) or pc<=0:
            return None,'PRICE_QA'
    if not(z[0][6]==z[1][6]==z[2][6]):return None,'CORPORATE_ACTION_BOUNDARY'
    return (float(np.log(z[0][2]/z[0][3])),10000*float(np.log(z[2][1]/z[1][1]))),None
rows=[];valid=[];stop=False;sizes=None
for r in selected:
    DAY=r['date'].replace('-','');assert re.fullmatch(r'\d{8}',DAY) and DAY<='20260924'
    ex,code=r['code'].split('.');sym=code+'.'+ex.upper()
    receipt={'date':DAY,'slot':int(r['adv_order'])};x=None
    if stop:receipt['status']='NOT_ATTEMPTED_BUDGET_OR_ACCESS'
    else:
        try:
            if sizes is None:sizes=fetch_sizes(DAY)
            if not all(n in sizes for n in specs):raise Gate('MISSING_STREAM')
            q=fetch_one('行情.parquet',specs['行情.parquet'],sizes['行情.parquet'],sym)
            t=fetch_one('逐笔成交.parquet',specs['逐笔成交.parquet'],sizes['逐笔成交.parquet'],sym)
            flow,s=qa(sym,q,t);receipt.update(s)
            if flow is not None:
                tt,tok=tm(t);price=arr(t,'price');vol=arr(t,'volume');tc=codes(t,'trade_code');bs=codes(t,'bs_flag')
                potential=tok&pos(price)&pos(vol)&(tc!='C')
                legal=(tc=='0') if sym.endswith('SZ') else np.isin(tc,['OTHER_OR_NULL','0'])
                good=potential&legal&session(tt);signed=good&np.isin(bs,['B','S'])
                gross=float(np.sum(price[good]*vol[good]/10000))
                n=price[signed]*vol[signed]/10000
                signed_gross=float(n.sum());coverage=ratio(signed_gross,gross)
                receipt['signed_notional_coverage']=coverage
                im=persist.imbalance(signed_gross,float(np.dot(n,np.where(bs[signed]=='B',1.,-1.))))
                if coverage is None or coverage<.99 or im is None:
                    receipt['status']='QA_FAIL';receipt['failures'].append('SIGNED_NOTIONAL_COVERAGE_OR_IMBALANCE')
                else:x=im
            if x is not None:
                price,reason=daily_prices(r)
                if price is None:receipt['label_status']=reason
                else:
                    receipt['label_status']='OK'
                    valid.append((x,price[0],int(r['adv_order']),price[1]))
        except Gate as e:
            why=str(e);receipt.update(status='READ_FAILED',reason=why)
            if why in ('BYTE_BUDGET','REQUEST_BUDGET','HTTP_429','HTTP_401','HTTP_403','TREE_HTTP_401','TREE_HTTP_403','TREE_HTTP_429'):stop=True
        except Exception as e:receipt.update(status='READ_FAILED',reason=type(e).__name__)
    rows.append(receipt);emit('FIR_XS_01_SLOT_QA',receipt)
result={'period':period,'status':'BLOCK_COMPLETE','planned_stock_days':12,'qa_pass_days':sum(r['status']=='QA_PASS' for r in rows),
        'metrics':block_metrics(valid),'budget':budget,'research_only':True,'raw_persisted':False}
p=Path('out');p.mkdir(exist_ok=True)
(p/'summary.json').write_text(json.dumps(result,indent=2,allow_nan=False))
(p/'qa.json').write_text(json.dumps(rows,indent=2,allow_nan=False))
emit('FIR_XS_01_BLOCK',result)
