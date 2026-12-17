import sys,math,json
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"cxq_seat_02"))
import pilot as b
import numpy as np
import pandas as pd
import duckdb
OUT=Path("cxq_05_output");OUT.mkdir(exist_ok=True)
def dump(n,o):(OUT/n).write_text(json.dumps(o,ensure_ascii=False,indent=2,default=str))
def main():
    b.verify();_,target,dates=b.read_lhb()
    src=Path("CXQ04")
    for line in (src/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            digest,fn=line.split(maxsplit=1);assert b.sha(src/fn.strip())==digest
    q=pd.read_csv(src/"candidate_decomposition.csv",dtype={"code":str,"date":str})
    assert len(q)==7891 and not q.duplicated(["date","code"]).any(),len(q)
    assert len(q[q.date>=b.SPLIT])==2866
    # Query as-of industry snapshot in original frozen mainboard dataset.
    d=duckdb.connect().execute("""select cast(d as varchar) AS "date", code, sector, cl, pc,
       case when cl>pc then 1 else 0 end as up
       from read_parquet(?) where d between ? and ? and ts=1 and st=0 and op>0 and cl>0 and pc>0
       and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0""",[str(b.MA),b.START,b.END]).df()
    d["date"]=pd.to_datetime(d.date).dt.strftime("%Y-%m-%d")
    d["code"]=d.code.str.split(".").str[-1]
    assert not d.duplicated(["date","code"]).any()
    market=d.groupby("date").up.agg(["sum","count"]).rename(columns={"sum":"market_up","count":"market_n"}).reset_index()
    d=d.merge(market,on="date",validate="many_to_one")
    ok=d.sector.notna()&~d.sector.astype(str).str.strip().isin(["","None","nan","未知","--","未分类","无"])
    d=d[ok].copy()
    g=d.groupby(["date","sector"]).up.agg(["sum","count"]).rename(columns={"sum":"sector_up","count":"sector_n"}).reset_index()
    d=d.merge(g,on=["date","sector"],validate="many_to_one")
    d=d[(d.sector_n>=11)&(d.market_n>1)].copy()
    d["breadth"]=(d.sector_up-d.up)/(d.sector_n-1)-(d.market_up-d.up)/(d.market_n-1)
    qa=q.merge(d[["date","code","sector","cl","breadth","sector_n"]],on=["date","code"],how="left",validate="one_to_one")
    target=set(target);next_date=dict(zip(dates[:-1],dates[1:]));qa["label_next"]=[int((next_date.get(t),c) in target) for t,c in zip(qa.date,qa.code)]
    qa["group"]=np.where(qa.breadth.ge(.1),"SUPPORT",np.where(qa.breadth.le(-.1),"ISOLATED","OTHER"))
    qa.to_csv(OUT/"candidate_breadth.csv",index=False)
    counts={}
    for k,f in [("train",qa[qa.date<b.SPLIT]),("test",qa[qa.date>=b.SPLIT])]:
        counts[k]={"events":len(f),"sector_usable":int(f.breadth.notna().sum()),"coverage":float(f.breadth.notna().mean()),"target_next":int(f.label_next.sum()),"groups":{n:{"n":len(g),"label_next":int(g.label_next.sum())} for n,g in f.groupby("group")}}
    print("BREADTH_GATE",json.dumps(counts,ensure_ascii=False),flush=True)
    assert counts["test"]["coverage"]>=.9
    pairs=[]
    for day,g in qa.groupby("date"):
        p=g[g.group=="SUPPORT"].sort_values("code");n=g[g.group=="ISOLATED"].sort_values("code")
        used=set()
        for _,x in p.iterrows():
            z=n[~n.code.isin(used)].copy()
            if z.empty:continue
            r=(z.signal_ret-x.signal_ret).abs();a=np.abs(np.log(z.prior_amount/x.prior_amount));v=np.abs(np.log(z.cl/x.cl))
            keep=(r<=1.5)&(a<=math.log(2))&(v<=math.log(2))
            z=z[keep].copy()
            if z.empty:continue
            z["distance"]=r[keep]/1.5+a[keep]/math.log(2)+v[keep]/math.log(2)
            y=z.sort_values(["distance","code"]).iloc[0];used.add(y.code)
            row=dict(date=day,support_code=x.code,isolated_code=y.code,support_label=int(x.label_next),isolated_label=int(y.label_next),support_breadth=x.breadth,isolated_breadth=y.breadth,support_sector=x.sector,isolated_sector=y.sector)
            for h in (2,5):
                row[f"s{h}"]=x[f"OPEN_ALL_{h}"];row[f"i{h}"]=y[f"OPEN_ALL_{h}"]
                row[f"ss{h}"]=x[f"OPEN_ALL_{h}_status"];row[f"is{h}"]=y[f"OPEN_ALL_{h}_status"]
            pairs.append(row)
    p=pd.DataFrame(pairs);assert len(p)>0,"no matching pairs";p.to_csv(OUT/"matched_pairs.csv",index=False)
    results={}
    for k,z in [("train",p[p.date<b.SPLIT]),("test",p[p.date>=b.SPLIT])]:
        z=z.copy();z["label_delta"]=z.support_label-z.isolated_label
        days=z.groupby("date").label_delta.mean()
        labels=int(z.support_label.sum()+z.isolated_label.sum());ld=int(z.groupby("date")[["support_label","isolated_label"]].sum().sum(axis=1).gt(0).sum())
        beh={"support":int(z.support_label.sum()),"isolated":int(z.isolated_label.sum()),"label_days":ld,"rate_diff":float(days.mean()),"ci":b.boot(days)}
        beh["gate"]="CANDIDATE" if labels>=20 and ld>=15 and beh["ci"][0]>0 else ("INCONCLUSIVE" if labels<20 or ld<15 else "NOT_SUPPORTED")
        rs={}
        for h in (2,5):
            a=f"s{h}";c=f"i{h}";z["delta"]=z[a]-z[c]
            assert z[[a,c]].notna().all().all()
            day=z.groupby("date")[[a,c,"delta"]].mean()
            sub={}
            for n,mask in [("2025H2",(day.index>="2025-07-01")&(day.index<"2026-01-01")),("2026YTD",day.index>="2026-01-01")]:
                sub[n]=float(day.delta[mask].mean()) if mask.any() else None
            unresolved=int((z[f"ss{h}"]=="UNRESOLVED").sum()+(z[f"is{h}"]=="UNRESOLVED").sum())
            r={"pairs":len(z),"days":len(day),"support":float(day[a].mean()),"isolated":float(day[c].mean()),"delta":float(day.delta.mean()),"support_ci":b.boot(day[a],20),"delta_ci":b.boot(day.delta,20),"subperiod":sub,"unresolved":unresolved}
            r["gate"]=bool(len(z)>=100 and len(day)>=30 and r["support_ci"][0]>0 and r["delta_ci"][0]>0 and all(v is not None and v>0 for v in sub.values()) and unresolved==0)
            rs[str(h)]=r
        results[k]={"behavior":beh,"returns":rs}
    s={"status":"RESEARCH_COMPLETE","counts":counts,"results":results,"research_gate":"CANDIDATE" if results["test"]["returns"]["2"]["gate"] else "NOT_QUALIFIED"}
    dump("summary.json",s);print("FINAL",json.dumps(s,ensure_ascii=False,default=str),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(b.sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
