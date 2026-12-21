"""Phase 2: schema-pinned independent measurement. Never export individual trades."""
import os,sys,json,hashlib, math
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from collections import Counter,defaultdict
import duckdb
from huggingface_hub import hf_hub_download
REPO="cooronxon/AShareTickData";REV="cf50faff46a1118524c83b386f32e47d710441f4"
DATES="2026-05-06 2026-05-07 2026-05-08 2026-05-11 2026-05-12 2026-05-13 2026-05-14 2026-05-15 2026-05-18 2026-05-19 2026-05-20 2026-05-21 2026-05-22 2026-05-25 2026-05-26 2026-05-27 2026-05-28 2026-05-29".split()
CODES="000651.XSHE 001896.XSHE 300274.XSHE 600410.XSHG 600900.XSHG 601899.XSHG".split()
SHA={"SHOrder":"c4eb238c2a0b072f716b1723a1efa1b77d820b708955619a73136895c005ff34","SZOrder":"2162079530e7026feb766a88af8dcd67b87d5c87c7e0312068d710891f335e17","Transaction":"e4ad4ad45b4dd2b23d19f1158cd859ba91400aefdc724eb1d3f96f46d3f3e43b"}
def emit(tag,x): print(tag,json.dumps(x,default=str,allow_nan=False),flush=True)
def fetch(k):
 p=hf_hub_download(REPO,"TickData/"+k+".parquet",repo_type="dataset",revision=REV,token=False,cache_dir=os.environ["RUNNER_TEMP"]+"/fdt13b")
 assert hashlib.file_digest(open(p,"rb"),"sha256").hexdigest()==SHA[k]
 return k,p
with ThreadPoolExecutor(max_workers=3) as e: p=dict(e.map(fetch,SHA))
c=duckdb.connect();c.execute("SET threads=2;SET memory_limit='5GB';SET TimeZone='Asia/Shanghai'")
for k,v in p.items():c.execute(f'CREATE VIEW {k} AS SELECT *,cast(time as date) d,cast(time AT TIME ZONE \'Asia/Shanghai\' as time) tm FROM read_parquet(\'{v}\')')
for k in p:
 actual=c.execute(f"SELECT DISTINCT d,code FROM {k}").fetchall()
 assert all(str(d) in DATES and code in CODES for d,code in actual), k
 emit("FDT13B2_SCOPE",dict(table=k,stockdays=len(actual),dates=len(set(d for d,_ in actual))))
ref=sys.argv[1];assert hashlib.file_digest(open(ref,'rb'),'sha256').hexdigest()=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
c.execute(f"""CREATE VIEW ref AS SELECT cast(d as date) d, upper(substr(code,4)||case when left(code,2)='sh' then '.XSHG' else '.XSHE' end) code,vol,amt,ts,st,pc,op,cl,hi,lo,fac FROM read_parquet('{ref}') WHERE d between '2026-05-06' and '2026-06-02'""")
c.execute("""CREATE VIEW trades AS SELECT *,cast(price as double)*cast(volume as double) a, right(code,4) ex FROM Transaction
WHERE price>0 AND volume>0 AND ((right(code,4)='XSHG' AND deal_type IN ('B','S','N')) OR (right(code,4)='XSHE' AND deal_type='F'))""")
qa=c.execute("""WITH a AS (SELECT d,code,count(*) n,count(distinct (channel,message_number)) unique_n,sum(volume) v,sum(a) amt FROM trades GROUP BY d,code)
SELECT a.d,a.code,a.n,a.unique_n, a.v=r.vol, abs(a.amt/nullif(r.amt,0)-1)<=0.0001, a.v/nullif(r.vol,0), a.amt/nullif(r.amt,0),r.ts,r.st FROM a LEFT JOIN ref r using(d,code) ORDER BY a.d,a.code""").fetchall()
gate={(str(d),code):bool(n==u and ve and ae and ts==1 and st==0) for d,code,n,u,ve,ae,vr,ar,ts,st in qa}
for ex in ('XSHG','XSHE'):
 sel=[r for r in qa if r[1].endswith(ex)]
 emit("FDT13B2_CONSERVATION",dict(exchange=ex,n_stockdays=len(sel),trades=sum(r[2] for r in sel),unique_stockdays=sum(r[2]==r[3] for r in sel),exact_volume=sum(r[4] is True for r in sel),amount_within_1bp=sum(r[5] is True for r in sel),full_pass=sum(gate[(str(r[0]),r[1])] for r in sel),ref_missing=sum(r[6] is None for r in sel),min_volume_ratio=min((float(r[6]) for r in sel if r[6] is not None),default=None),max_volume_ratio=max((float(r[6]) for r in sel if r[6] is not None),default=None)))
# Calibrate submitted direction labels solely from uniquely linked counterparty roles.
# SH type 0 is a *candidate* submission; SZ order type 2 = limit order per SZSE spec.
# Verify accepted SH mapped roles with held-out order links; do not classify other labels.
cross=defaultdict(Counter);audit=defaultdict(Counter);win=[];mapped={}
for idx,d in enumerate(DATES):
 phase="cal" if idx<6 else "holdout"
 for ex,tab,idcol,typ in [('XSHG','SHOrder','order_number','0'),('XSHE','SZOrder','message_number','2')]:
  c.execute(f"""CREATE OR REPLACE TEMP TABLE o AS SELECT code,channel,{idcol} oid,any_value(direction) dir,any_value(time) ot,any_value(message_number) seq,any_value(price) px,any_value(volume) ov
  FROM {tab} WHERE d=DATE '{d}' AND cast(order_type as varchar)='{typ}' AND price>0 AND volume>0 AND {idcol}>0
  GROUP BY code,channel,oid HAVING count(*)=1""")
  c.execute(f"""CREATE OR REPLACE TEMP TABLE j AS SELECT t.*,b.dir bd,s.dir sd,b.ot bt,s.ot st,b.seq bseq,s.seq sseq,b.px bp,s.px sp,b.ov bv,s.ov sv
  FROM trades t LEFT JOIN o b ON t.code=b.code AND t.channel=b.channel AND t.buy_number=b.oid
  LEFT JOIN o s ON t.code=s.code AND t.channel=s.channel AND t.sell_number=s.oid
  WHERE t.d=DATE '{d}' AND t.ex='{ex}' AND ((t.tm>=TIME '09:30:00' AND t.tm<TIME '11:30:00') OR (t.tm>=TIME '13:00:00' AND t.tm<TIME '14:57:00'))""")
  roles=c.execute("SELECT bd,sd,count(*) FROM j WHERE bd IS NOT NULL AND sd IS NOT NULL AND bt<=time AND st<=time AND bp>=price AND sp<=price AND bv>=volume AND sv>=volume GROUP BY bd,sd").fetchall()
  for bd,sd,n in roles:cross[(phase,ex)][(int(bd),int(sd))]+=n
  # SH labels are calibrated before holdout and no return is consulted.
  if idx==5 and cross[("cal",ex)]:
   pairs=cross[("cal",ex)];pair,count=pairs.most_common(1)[0]
   mapped[ex]=pair if pair[0]!=pair[1] and count==sum(pairs.values()) else None
   emit("FDT13B2_CALIBRATION",dict(exchange=ex,role_pairs=[(list(z),n) for z,n in pairs.items()],mapping=mapped[ex]))
  # Calculate strict direction also in cal using role ids without guessed label; require distinct labels.
  # On SH, no require seq (order message numbering may differ), use exact later time and passive price.
  # On SZ, require message sequence consistent with the independent strict clock order.
  seqbuy=" AND bseq>sseq AND bseq<message_number" if ex=="XSHE" else ""
  seqsell=" AND sseq>bseq AND sseq<message_number" if ex=="XSHE" else ""
  role="bd IS NOT NULL AND sd IS NOT NULL AND bd<>sd"
  if idx>=6:
   if mapped.get(ex) is None:role="FALSE"
   else:role+=f" AND bd={mapped[ex][0]} AND sd={mapped[ex][1]}"
  base=f"{role} AND bt<=time AND st<=time AND bp>=price AND sp<=price AND bv>=volume AND sv>=volume"
  c.execute(f"""CREATE OR REPLACE TEMP TABLE q AS SELECT *,CASE WHEN ({base}) AND bt=time AND st<time AND sp=price {seqbuy} THEN 1 WHEN ({base}) AND st=time AND bt<time AND bp=price {seqsell} THEN -1 ELSE 0 END strictdir FROM j""")
  rr=c.execute("""SELECT count(*) n,sum(a) a,count(*) FILTER(WHERE bd IS NOT NULL AND sd IS NOT NULL) joined, count(*) FILTER(WHERE strictdir<>0) strict_n,coalesce(sum(a) FILTER(WHERE strictdir<>0),0) strict_a,
  count(*) FILTER(WHERE strictdir=1 AND deal_type='B' OR strictdir=-1 AND deal_type='S') agree,
  count(*) FILTER(WHERE strictdir<>0 AND deal_type IN ('B','S')) comparison,
  count(*) FILTER(WHERE deal_type='N') neutral,
  count(*) FILTER(WHERE strictdir=1) buy, count(*) FILTER(WHERE strictdir=-1) sell
  FROM q""").fetchone()
  for name,val in zip(["n","amount","joined","strict_n","strict_a","agree","comparison","neutral","buy","sell"],rr):audit[(phase,ex)][name]+=val or 0
  # Only direct strict classification, even if SH vendor B/S agrees; no extrapolation.
  # Fixed equal-time windows from 13A, all unresolved notional takes either sign.
  if idx>=6 and mapped.get(ex):
   for r in c.execute("""SELECT code, 
   sum(a) FILTER(WHERE tm>=TIME '14:14:00' AND tm<TIME '14:29:00') a1,
   sum(a*strictdir) FILTER(WHERE tm>=TIME '14:14:00' AND tm<TIME '14:29:00') q1,
   sum(case when strictdir=0 then a else 0 end) FILTER(WHERE tm>=TIME '14:14:00' AND tm<TIME '14:29:00') u1,
   sum(a) FILTER(WHERE tm>=TIME '14:29:00' AND tm<TIME '14:44:00') a2,
   sum(a*strictdir) FILTER(WHERE tm>=TIME '14:29:00' AND tm<TIME '14:44:00') q2,
   sum(case when strictdir=0 then a else 0 end) FILTER(WHERE tm>=TIME '14:29:00' AND tm<TIME '14:44:00') u2,
   arg_max(price,(time,message_number)) FILTER(WHERE tm>=TIME '14:13:30' AND tm<TIME '14:14:00') p0,
   arg_max(price,(time,message_number)) FILTER(WHERE tm>=TIME '14:28:30' AND tm<TIME '14:29:00') p1,
   arg_max(price,(time,message_number)) FILTER(WHERE tm>=TIME '14:43:30' AND tm<TIME '14:44:00') p2
   FROM q GROUP BY code""").fetchall():
    code,a1,q1,u1,a2,q2,u2,p0,p1,p2=r
    if not gate.get((d,code),False) or code.startswith('300') or any(v is None for v in r[1:]):continue
    l1,h1=q1-u1,q1+u1;l2,h2=q2-u2,q2+u2
    state='unresolved'
    if h1<0:
     if h2<0 and l2>h1:state='sell_weakens'
     elif h2<l1:state='sell_continues'
     elif l2>0:state='sell_reverses'
    if l1>0:
     if l2>0 and h2<l1:state='buy_weakens'
     elif l2>h1:state='buy_continues'
     elif h2<0:state='buy_reverses'
    win.append((ex,state,float(p1/p0-1)*10000,float(p2/p0-1)*10000))
 emit("FDT13B2_DAY_DONE",dict(date=d,phase=phase))
for (phase,ex),counter in cross.items():
 emit("FDT13B2_ROLES",dict(phase=phase,exchange=ex,pairs=[(list(z),n) for z,n in counter.items()]))
for (phase,ex),k in audit.items():
 emit("FDT13B2_DIRECTION",dict(phase=phase,exchange=ex,**k,coverage=k["strict_a"]/k["amount"] if k["amount"] else None,agreement=k["agree"]/k["comparison"] if k["comparison"] else None))
for ex in ("XSHE","XSHG"):
 g=[w for w in win if w[0]==ex]
 emit("FDT13B2_WINDOWS",dict(exchange=ex,eligible=len(g),states=dict(Counter(w[1] for w in g))))
emit("FDT13B2_GATE",dict(status="MEASUREMENT_ONLY",alpha_tested=False,raw_exported=False,window_count=len(win),nonambiguous=sum(x[1]!='unresolved' for x in win)))
