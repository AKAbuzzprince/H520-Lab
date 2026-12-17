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
MAX_BYTES=512*1024**2;MAX_REQ=20000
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


from pathlib import Path
rows=[]
for DAY in ['20250428','20250429']:
    d={'date':DAY}
    try:
        sizes=fetch_sizes(DAY)
        with Remote('逐笔成交.parquet',sizes['逐笔成交.parquet']) as f:
            f.seek(-8,2)
            if f.read(8)[-4:]!=b'PAR1':raise Gate('INVALID_MAGIC')
            par=pq.ParquetFile(f,pre_buffer=False)
            d.update(status='SCHEMA_READ',fields=[{'name':x.name,'type':str(x.type)} for x in par.schema_arrow],row_groups=par.metadata.num_row_groups)
    except Gate as e:d.update(status='FAILED',reason=str(e))
    except Exception as e:d.update(status='FAILED',reason=type(e).__name__)
    rows.append(d)
    emit('FIR_SCHEMA',d)
p=Path('out');p.mkdir(exist_ok=True)
(p/'schema.json').write_text(json.dumps({'status':'METADATA_ONLY','raw_persisted':False,'rows':rows,'budget':budget},ensure_ascii=False,indent=2))
