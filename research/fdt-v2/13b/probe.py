"""Inspect new immutable public source; only aggregate diagnostics leave runner."""
import os, re, json, hashlib
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import duckdb
from huggingface_hub import hf_hub_download
import pyarrow.parquet as pq
REPO="cooronxon/AShareTickData"
REV="cf50faff46a1118524c83b386f32e47d710441f4"
FILES={"SHOrder":227114782,"SZOrder":130708901,"Transaction":332057898}
DATES="2026-05-06 2026-05-07 2026-05-08 2026-05-11 2026-05-12 2026-05-13 2026-05-14 2026-05-15 2026-05-18 2026-05-19 2026-05-20 2026-05-21 2026-05-22 2026-05-25 2026-05-26 2026-05-27 2026-05-28 2026-05-29".split()
CODES="000651.XSHE 001896.XSHE 300274.XSHE 600410.XSHG 600900.XSHG 601899.XSHG".split()
def emit(tag,x): print(tag,json.dumps(x,default=str,allow_nan=False),flush=True)
def fetch(item):
 k,size=item
 p=hf_hub_download(REPO,"TickData/"+k+".parquet",repo_type="dataset",revision=REV,token=False,cache_dir=os.environ["RUNNER_TEMP"]+"/fdt13b")
 assert Path(p).stat().st_size==size
 f=pq.ParquetFile(p)
 emit("FDT13B_FILE",dict(table=k,bytes=size,sha256=hashlib.file_digest(open(p,"rb"),"sha256").hexdigest(),rows=f.metadata.num_rows,row_groups=f.metadata.num_row_groups,schema=str(f.schema_arrow)))
 return k,p
with ThreadPoolExecutor(max_workers=3) as ex: paths=dict(ex.map(fetch,FILES.items()))
c=duckdb.connect();c.execute("SET threads=2;SET memory_limit='5GB';SET TimeZone='Asia/Shanghai'")
def ident(k):return '"'+k.replace('"','""')+'"'
def resolve(cols,aliases):
 normal=lambda z:re.sub('[^a-z0-9]','',z.lower())
 for a in aliases:
  matching=[x for x in cols if normal(x)==normal(a)]
  if len(matching)==1:return matching[0]
 return None
M={}
for key,p in paths.items():
 c.execute(f"CREATE VIEW {key} AS SELECT * FROM read_parquet('{p}')")
 cols=[x[0] for x in c.execute(f"DESCRIBE {key}").fetchall()]
 out={}
 for col in cols:
  name=col.lower()
  if any(term in name for term in ("type","side","flag","function","direction","exchange","market","channel")):
   q=ident(col)
   rows=c.execute(f"SELECT CAST({q} AS VARCHAR),count(*) FROM {key} GROUP BY 1 ORDER BY 2 DESC LIMIT 20").fetchall()
   out[col]=rows
 emit("FDT13B_CATEGORIES",dict(table=key,categories=out))
 M[key]={k:resolve(cols,v) for k,v in {
 "ts":["ts","timestamp","time","datetime","trade_time","order_time"],
 "code":["code","ticker","symbol","security_id","securityid","instrument"],
 "price":["price","trade_price","order_price","lastprice","execprice"],
 "size":["volume","size","qty","quantity","trade_volume","order_volume","order_qty","trade_qty","trade_size","order_size","execqty"],
 "buy":["buy_order_id","buy_order_no","buy_no","bid_order_id","bid_order_no","buyorder","bid_appl_seq_num","bidapplseqnum"],
 "sell":["sell_order_id","sale_order_id","sell_order_no","sale_order_no","sell_no","ask_order_id","ask_order_no","offer_appl_seq_num","offerapplseqnum"],
 "order":["order_id","order_no","order_index","order_number","orderno","applseqnum","appl_seq_num","order_seq"],
 "seq":["source_seq","seq","sequence","applseqnum","appl_seq_num","index"],
 "side":["side","bs_flag","bsflag","order_side","trade_side","direction","order_direction"],
 "type":["type","exec_type","execution_type","trade_type","order_type","event_type","ordertype","tradetype","exectype"]}.items()}
 emit("FDT13B_FIELD_CANDIDATES",dict(table=key,mapping=M[key]))
# Exact calendar span, PIT volume conservation with all positive price/size records, never tune units.
t=M["Transaction"]
if any(t[k] is None for k in ("ts","code","price","size")):
 emit("FDT13B_GATE",dict(status="BLOCK_SCHEMA",alpha_tested=False))
 raise SystemExit(0)
ts,code,price,size=[ident(t[k]) for k in ("ts","code","price","size")]
# README defines milliseconds since epoch for L1, validate L2 time span before use.
v=f"SELECT cast(to_timestamp(try_cast({ts} as DOUBLE)/1000) as date) d, cast({code} as varchar) code, try_cast({price} as double) p, try_cast({size} as double) v FROM Transaction"
c.execute("CREATE VIEW tx0 AS "+v)
span=c.execute("SELECT min(d),max(d),count(distinct d),count(distinct code) FROM tx0").fetchone()
emit("FDT13B_SPAN",dict(min=span[0],max=span[1],dates=span[2],codes=span[3]))
actual=c.execute("SELECT DISTINCT d,code FROM tx0").fetchall()
if any(str(d) not in DATES or code not in CODES for d,code in actual):
 emit("FDT13B_GATE",dict(status="BLOCK_SCOPE_OR_CLOCK",alpha_tested=False));raise SystemExit(0)
import sys
ref=sys.argv[1]
assert hashlib.file_digest(open(ref,'rb'),'sha256').hexdigest()=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
c.execute(f"""CREATE VIEW ref AS SELECT cast(d as date) d, upper(substr(code,4)||case when left(code,2)='sh' then '.XSHG' else '.XSHE' end) code,vol,amt,ts FROM read_parquet('{ref}') WHERE d between '2026-05-06' and '2026-05-29'""")
rows=c.execute("""WITH a AS (SELECT d,code,count(*) FILTER(WHERE p>0 and v>0) n, sum(v) FILTER(WHERE p>0 and v>0) vol,sum(p*v) FILTER(WHERE p>0 and v>0) amt,count(*) FILTER(WHERE p<=0 or v<=0 or p is null or v is null) nonpositive FROM tx0 GROUP BY d,code)
SELECT right(a.code,4) exchange,count(*) n_stockdays,sum(n) trades,sum(nonpositive) nonpositive,count(*) FILTER(WHERE r.vol=a.vol) vol_exact,count(*) FILTER(WHERE abs(a.amt/r.amt-1)<=0.0001) amt_close,count(*) FILTER(WHERE r.vol=a.vol and abs(a.amt/r.amt-1)<=0.0001) both_match,count(*) FILTER(WHERE r.vol is null) ref_missing,median(a.vol/nullif(r.vol,0)) vol_ratio,median(a.amt/nullif(r.amt,0)) amt_ratio FROM a LEFT JOIN ref r USING(d,code) GROUP BY 1 ORDER BY 1""").fetchall()
emit("FDT13B_CONSERVATION",dict(columns=["exchange","n_stockdays","trades","nonpositive","vol_exact","amt_close","both_match","ref_missing","vol_ratio","amt_ratio"],rows=rows))
emit("FDT13B_GATE",dict(status="SCHEMA_CONSERVATION_PROBE_ONLY",alpha_tested=False,direction_validated=False))
