import sys,json,math,hashlib
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"cxq_seat_02"))
import pilot as b
import numpy as np
import pandas as pd
import duckdb
OUT=Path("cxq_07_output");OUT.mkdir(exist_ok=True)
SRC=Path("CXQ05")
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def stat(x):
    if len(x)==0:return {"days":0,"mean":None,"ci":[None,None],"subperiod":{}}
    return {"days":len(x),"mean":float(x.mean()),"ci":b.boot(x,20),"subperiod":{k:float(x[m].mean()) if m.any() else None for k,m in [("2025H2",(x.index>="2025-07-01")&(x.index<"2026-01-01")),("2026YTD",x.index>="2026-01-01")]}}
def main():
    assert b.sha(b.MA)==b.FROZEN
    for line in (SRC/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            h,n=line.split(maxsplit=1);assert b.sha(SRC/n.strip())==h,n
    q=pd.read_csv(SRC/"candidate_breadth.csv",dtype={"date":str,"code":str})
    assert len(q)==7891 and not q.duplicated(["date","code"]).any()
    con=duckdb.connect()
    dates=[str(x[0])[:10] for x in con.execute("select distinct d from read_parquet(?) where d between ? and ? order by d",[str(b.MA),b.START,b.END]).fetchall()]
    assert len(dates)==905 and max(dates)==b.END
    prev=dict(zip(dates[1:],dates[:-1]))
    d=con.execute("""select cast(d as varchar) AS "date",code,sector,
       case when cl>pc then 1 else 0 end as up
       from read_parquet(?) where d between ? and ? and ts=1 and st=0 and op>0 and cl>0 and pc>0
       and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0""",[str(b.MA),b.START,b.END]).df()
    d["date"]=pd.to_datetime(d.date).dt.strftime("%Y-%m-%d")
    d["code"]=d.code.str.split(".").str[-1]
    assert not d.duplicated(["date","code"]).any()
    m=d.groupby("date").up.agg(["sum","count"]).rename(columns={"sum":"mu","count":"mn"}).reset_index()
    d=d.merge(m,on="date",validate="many_to_one")
    d=d[d.sector.notna()&~d.sector.astype(str).str.strip().isin(["","None","nan","未知","--","未分类","无"])].copy()
    g=d.groupby(["date","sector"]).up.agg(["sum","count"]).rename(columns={"sum":"su","count":"sn"}).reset_index()
    d=d.merge(g,on=["date","sector"],validate="many_to_one")
    d=d[(d.sn>=11)&(d.mn>1)].copy()
    d["breadth"]=(d.su-d.up)/(d.sn-1)-(d.mu-d.up)/(d.mn-1)
    replay=q.merge(d[["date","code","breadth"]],on=["date","code"],how="left",suffixes=("","_replay"),validate="one_to_one")
    assert np.allclose(replay.breadth,replay.breadth_replay,equal_nan=True,atol=1e-10)
    q["prev_date"]=q.date.map(prev)
    lag=d[["date","code","sector","breadth"]].rename(columns={"date":"prev_date","sector":"prev_sector","breadth":"prev_breadth"})
    q=q.merge(lag,on=["prev_date","code"],how="left",validate="many_to_one")
    bs=set(zip(q.date,q.code));q["prior_core"]=[int((p,c) in bs) for p,c in zip(q.prev_date,q.code)]
    q["valid"]=q.prev_date.ge(dates[20])&q.breadth.notna()&q.prev_breadth.notna()&(q.sector==q.prev_sector)
    q["state"]="OTHER"
    s=q.breadth.ge(.1);p=q.prev_breadth.ge(.1);c=q.prior_core.eq(1);v=q.valid
    for name,mask in [("LEADER_FIRST",s&~p&c),("PEER_FIRST",s&p&~c),("SAME_DAY_NEW",s&~p&~c),("PERSISTENT",s&p&c),("ISOLATED_REPEAT",q.breadth.le(-.1)&~p&c)]:
        q.loc[v&mask,"state"]=name
    q.to_csv(OUT/"states.csv",index=False)
    pairs=[]
    # Primary timing contrast, secondary confirmation vs isolation. No outcomes used in selection.
    for contrast,a,z in [("TIMING","LEADER_FIRST","PEER_FIRST"),("CONFIRMATION","LEADER_FIRST","ISOLATED_REPEAT")]:
        for day,g in q[q.valid].groupby("date"):
            aa=g[g.state==a].sort_values("code");zz=g[g.state==z].sort_values("code")
            used=set()
            for x in aa.itertuples():
                y=zz[~zz.code.isin(used)].copy()
                if y.empty:continue
                r=(y.signal_ret-x.signal_ret).abs();u=np.abs(np.log(y.prior_amount/x.prior_amount));w=np.abs(np.log(y.cl/x.cl))
                keep=(r<=1.5)&(u<=math.log(2))&(w<=math.log(2))
                if contrast=="CONFIRMATION":keep&=(y.prev_breadth-x.prev_breadth).abs()<=.1
                y["distance"]=r/1.5+(u+w)/math.log(2)
                y=y[keep]
                if y.empty:continue
                y=y.sort_values(["distance","code"]).iloc[0];used.add(y.code)
                row={"contrast":contrast,"date":day,"a_code":x.code,"b_code":y.code,"a_state":a,"b_state":z,"a_breadth":x.breadth,"b_breadth":y.breadth,"a_prev_breadth":x.prev_breadth,"b_prev_breadth":y.prev_breadth,"a_signal_ret":x.signal_ret,"b_signal_ret":y.signal_ret,"a_label":x.label_next,"b_label":y.label_next}
                for h in (2,5):
                    for k,o in [("a",x),("b",y)]:
                        row[f"{k}{h}"]=getattr(o,f"OPEN_ALL_{h}")
                        row[f"{k}s{h}"]=getattr(o,f"OPEN_ALL_{h}_status")
                pairs.append(row)
    t=pd.DataFrame(pairs);t.to_csv(OUT/"pairs.csv",index=False)
    out={}
    for name,mask in [("train",q.date<b.SPLIT),("test",q.date>=b.SPLIT)]:
        z=q[mask];r={"events":len(z),"valid":int(z.valid.sum()),"states":{},"contrasts":{}}
        for k,g in z[z.valid].groupby("state"):
            r["states"][k]={"events":len(g),"days":g.date.nunique(),"target_next":int(g.label_next.sum()),"r2":stat(g.groupby("date").OPEN_ALL_2.mean()),"r5":stat(g.groupby("date").OPEN_ALL_5.mean())}
        for k in ("TIMING","CONFIRMATION"):
            p=t[(t.contrast==k)&((t.date<b.SPLIT) if name=="train" else (t.date>=b.SPLIT))].copy() if len(t) else t.copy()
            cr={"pairs":len(p),"days":p.date.nunique() if len(p) else 0,"horizons":{}}
            if len(p):
                cr["target_next"]=[int(p.a_label.sum()),int(p.b_label.sum())]
                for h in (2,5):
                    a=f"a{h}";c=f"b{h}";p["delta"]=p[a]-p[c]
                    assert p[[a,c]].notna().all().all()
                    d=p.groupby("date")[[a,c,"delta"]].mean()
                    both=p[(p[f"as{h}"]=="CLOSED")&(p[f"bs{h}"]=="CLOSED")]
                    un=int((p[f"as{h}"]=="UNRESOLVED").sum()+(p[f"bs{h}"]=="UNRESOLVED").sum())
                    v={"a":stat(d[a]),"b":stat(d[c]),"delta":stat(d.delta),"common_filled":stat(both.groupby("date").delta.mean()),"common_filled_pairs":len(both),"unresolved":un}
                    v["diagnostic_gate"]=bool(len(p)>=100 and len(d)>=30 and v["delta"]["ci"][0]>0 and all(x is not None and x>0 for x in v["delta"]["subperiod"].values()) and un==0)
                    cr["horizons"][str(h)]=v
            r["contrasts"][k]=cr
        out[name]=r
    result={"status":"RESEARCH_COMPLETE","windows":out,"qualification":"RESEARCH_ONLY","primary":"TIMING_2","note":"Daily temporal ordering proxy; not intraday or causal; reused historical sample."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(b.sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
