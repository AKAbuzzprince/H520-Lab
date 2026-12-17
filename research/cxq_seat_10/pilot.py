import hashlib,json,re
from pathlib import Path
import pandas as pd
import numpy as np
import duckdb
SRC=Path("CXQ");MA=Path("MA/dev.parquet");OUT=Path("cxq_10_output");OUT.mkdir(exist_ok=True)
START="2023-01-01";END="2026-09-24";SPLIT="2025-07-01"
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def clean_code(s):return s.astype(str).str.replace(r"\.0$","",regex=True).str.zfill(6)
def single(s):
    s=s.astype(str)
    return s.str.contains("日",na=False)&~s.str.contains("连续|累计|三日|两日|多日|3个交易日|三天|无价格涨跌幅限制|无涨跌幅限制|首次公开发行",na=False)
def stat(s):
    a=pd.to_numeric(s,errors="coerce").dropna()
    return {"n":len(a),"median":float(a.median()) if len(a) else None,"mean":float(a.mean()) if len(a) else None,"q25":float(a.quantile(.25)) if len(a) else None,"q75":float(a.quantile(.75)) if len(a) else None}
def describe(g):
    return {"events":len(g),"days":g.date.nunique(),"codes":g.code.nunique(),"buy":int(g.action.eq("BUY").sum()),"sell":int(g.action.eq("SELL").sum()),"features":{k:stat(g[k]) for k in ["prior5","prior20","today_ret","from_high20","net_to_gross","gap","prior_lhb5","prior_lhb20"]}}
def main():
    assert sha(MA)=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
    for line in (SRC/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            h,n=line.split(maxsplit=1);assert sha(SRC/n.strip())==h,n
    raw=pd.read_csv(SRC/"seat_raw.csv",dtype={"SECURITY_CODE":str});assert len(raw)==758
    assert raw.OPERATEDEPT_NAME.eq("中国银河证券股份有限公司大连黄河路证券营业部").all() and raw.OPERATEDEPT_CODE.nunique()==1
    z=raw[["TRADE_DATE","SECURITY_CODE","SECURITY_NAME_ABBR","ACT_BUY","ACT_SELL","NET_AMT","EXPLANATION"]].copy()
    z.columns=["date","code","name","buy","sell","net","reason"]
    z["date"]=pd.to_datetime(z.date).dt.strftime("%Y-%m-%d");z["code"]=clean_code(z.code)
    assert z.date.between(START,END).all()
    z=z[z.code.str.match(r"^(?:00[0-3]|60[0135])\d{3}$")&~z.name.astype(str).str.contains("ST|退",case=False)].copy()
    z["single"]=single(z.reason)
    for c in ["buy","sell","net"]:z[c]=pd.to_numeric(z[c],errors="coerce")
    ref=pd.read_csv(SRC/"seat_clean.csv",dtype={"date":str,"code":str})
    assert len(ref)==202 and int(ref.net.gt(0).sum())==111
    obs=[]
    for (day,code),g in z.groupby(["date","code"]):
        a=g[g.single].dropna(subset=["buy","sell","net"])
        mixed=bool((~g.single).any())
        row={"date":day,"code":code,"action":"AMBIGUOUS","mixed":mixed,"reason_rows":len(g),"buy":np.nan,"sell":np.nan,"net":np.nan}
        if len(a):
            v=a[["buy","sell","net"]].to_numpy()
            assert np.isclose(v[:,0]-v[:,1],v[:,2],rtol=1e-5,atol=2).all()
            if np.allclose(v,v[0],rtol=1e-5,atol=2):
                row.update(buy=v[0,0],sell=v[0,1],net=v[0,2],action="BUY" if v[0,2]>0 else "SELL" if v[0,2]<0 else "FLAT_NET")
        obs.append(row)
    d=pd.DataFrame(obs).sort_values(["code","date"]).reset_index(drop=True)
    chk=d[d.action.ne("AMBIGUOUS")].merge(ref,on=["date","code"],suffixes=("","_ref"),validate="one_to_one")
    assert len(chk)==len(ref)==int(d.action.ne("AMBIGUOUS").sum())
    assert np.allclose(chk[["buy","sell","net"]],chk[["buy_ref","sell_ref","net_ref"]],rtol=1e-5,atol=2)
    con=duckdb.connect()
    dates=[str(x[0])[:10] for x in con.execute("select distinct d from read_parquet(?) where d between ? and ? order by d",[str(MA),START,END]).fetchall()]
    assert len(dates)==905 and dates[-1]==END
    ix={x:i for i,x in enumerate(dates)};d["idx"]=d.date.map(ix);assert d.idx.notna().all()
    d["idx"]=d.idx.astype(int)
    d["net_to_gross"]=d.net/(d.buy+d.sell)
    # Market-wide single-day LHB disclosure history, not seat-specific.
    rawm=pd.concat([pd.read_csv(p,dtype={"代码":str}) for p in sorted(SRC.glob("market_*.csv"))],ignore_index=True);assert len(rawm)==71728
    rawm["date"]=pd.to_datetime(rawm["上榜日"]).dt.strftime("%Y-%m-%d");rawm["code"]=clean_code(rawm["代码"])
    rawm=rawm[rawm.code.str.match(r"^(?:00[0-3]|60[0135])\d{3}$")&~rawm["名称"].astype(str).str.contains("ST|退",case=False)&single(rawm["上榜原因"])]
    lhb={c:np.array(sorted({ix[t] for t in g.date if t in ix})) for c,g in rawm.groupby("code")}
    d["prior_lhb5"]=[int(np.searchsorted(lhb.get(c,np.array([])),i)-np.searchsorted(lhb.get(c,np.array([])),i-5)) for c,i in zip(d.code,d.idx)]
    d["prior_lhb20"]=[int(np.searchsorted(lhb.get(c,np.array([])),i)-np.searchsorted(lhb.get(c,np.array([])),i-20)) for c,i in zip(d.code,d.idx)]
    # Prefix-state, no forward information in classification. Ambiguous preceding observations never imply flat.
    d["prev_action"]=d.groupby("code").action.shift()
    d["gap"]=d.idx-d.groupby("code").idx.shift()
    d["state"]=np.where(d.gap.isna()|(d.gap>20),"NO_RECENT_DISCLOSURE",np.where(d.prev_action.eq("BUY"),"AFTER_BUY",np.where(d.prev_action.eq("SELL"),"AFTER_SELL","AFTER_UNKNOWN")))
    d["left_censored"]=d.idx.lt(20)
    d.loc[d.left_censored,"state"]="LEFT_CENSORED"
    # Earliest next publicly observable event only, never equate non-disclosure with holding/selling.
    next_action=d.groupby("code").action.shift(-1);next_idx=d.groupby("code").idx.shift(-1);next_date=d.groupby("code").date.shift(-1)
    d["next_date"]=next_date;d["next_gap"]=next_idx-d.idx
    for h in (5,20):
        # Exclude across split in train and end in test; no retrospectively truncated window.
        boundary=np.where(d.date.lt(SPLIT),np.searchsorted(dates,SPLIT)-1,len(dates)-1)
        eligible=d.idx+h<=boundary
        d[f"next{h}"]=np.where(~eligible,"RIGHT_CENSORED",np.where(d.next_gap.le(h),next_action.fillna("NO_DISCLOSURE"),"NO_DISCLOSURE"))
        assert not ((d[f"next{h}"]!="RIGHT_CENSORED")&(d.idx+h>boundary)).any()
    # Sample bar panel; historical stage uses only adjusted-price comparisons through observation date.
    con.register("codes",d[["code"]].drop_duplicates())
    bar=con.execute("""select split_part(p.code,'.',2) as code,cast(p.d as varchar) as dt,op,hi,lo,cl,pc,fac,ts,st,vol,amt,tr
    from read_parquet(?) p join codes c on split_part(p.code,'.',2)=c.code
    where d between ? and ? order by code,dt""",[str(MA),START,END]).df()
    assert not bar.duplicated(["code","dt"]).any()
    profiles=[]
    for c,g in bar.groupby("code"):
        a=g.set_index("dt").reindex(dates)
        good=a.ts.eq(1)&a.st.eq(0)&a.op.gt(0)&a.cl.gt(0)&a.pc.gt(0)&a.hi.ge(a[["op","cl"]].max(axis=1))&a.lo.le(a[["op","cl"]].min(axis=1))&a.lo.gt(0)&a.vol.gt(0)&a.amt.gt(0)&a.fac.gt(0)&a.tr.between(0,100)
        x=(a.cl*a.fac).where(good);hi=(a.hi*a.fac).where(good)
        bridge=(a.pc*a.fac/x.shift(1)-1).abs().gt(.005)&good&good.shift(1,fill_value=False)
        clean=good&~bridge
        q=pd.DataFrame({"date":dates,"code":c,"prior5":((x.shift(1)/x.shift(6)-1).where(clean.shift(1).rolling(6).sum().eq(6))).to_numpy(),
            "prior20":((x.shift(1)/x.shift(21)-1).where(clean.shift(1).rolling(21).sum().eq(21))).to_numpy(),
            "today_ret":(a.cl/a.pc-1).where(good).to_numpy(),
            "from_high20":(x/hi.shift(1).rolling(20,min_periods=20).max()-1).where(clean.rolling(21).sum().eq(21)).to_numpy()})
        profiles.append(q)
    p=pd.concat(profiles,ignore_index=True);d=d.merge(p,on=["date","code"],how="left",validate="one_to_one")
    d.to_csv(OUT/"observation_tape.csv",index=False)
    result={}
    for name,g in [("train",d[d.date<SPLIT]),("test",d[d.date>=SPLIT])]:
        clear=g[g.action.isin(["BUY","SELL"])]
        out={"observed_keys":len(g),"ambiguous_keys":int(g.action.eq("AMBIGUOUS").sum()),"mixed_single_and_multi":int((g.mixed&g.action.ne("AMBIGUOUS")).sum()),"actions":{},"buy_states":{},"next_after_buy":{}}
        for k,v in clear.groupby("action"):out["actions"][k]=describe(v)
        buys=clear[clear.action.eq("BUY")]
        for k,v in buys.groupby("state"):out["buy_states"][k]=describe(v)
        for h in (5,20):
            key=f"next{h}";out["next_after_buy"][str(h)]={}
            for label,v in [("ALL",buys),*list(buys.groupby("state"))]:
                z=v[v[key].ne("RIGHT_CENSORED")]
                out["next_after_buy"][str(h)][label]={"mature":len(z),"censored":len(v)-len(z),"counts":z[key].value_counts().to_dict(),"observed_sell_rate":float(z[key].eq("SELL").mean()) if len(z) else None}
        result[name]=out
    s={"status":"SEQUENCE_DIAGNOSTIC_COMPLETE","qualification":"DESCRIPTIVE_ONLY","raw_rows":len(raw),"single_day_keys":len(ref),"observed_keys":len(d),"ambiguous_keys":int(d.action.eq("AMBIGUOUS").sum()),"windows":result,"note":"Observed public net disclosure is not position, investor identity, actual trade timing or a complete transaction ledger. No-disclosure unknown; no retrospective trade returns."}
    dump("summary.json",s);print("FINAL",json.dumps(s,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
