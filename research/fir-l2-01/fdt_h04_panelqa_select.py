import re, json, csv, hashlib, sys
from collections import Counter
from datetime import date
from pathlib import Path
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
S={
"2023-04-03":("60644e67f33fc21b83b3734d9ff6373e111adcc7ec5f2b27af403fb814a857cb","2023-04-03"),
"2024-08-01":("bbc8b6ab40f7d18b02dfbdd5d3a2081cbee5a74a9b9d76938fda121cb2dfdce6","2024-07-29"),
"2025-05-06":("7fd0b4ae2e2b2c74c7172cbbdf35bc4b8fdaa74dc8698cc8d46e08dcc78d5e0b","2025-05-05"),
"2026-04-01":("52c55806ae23e41f0629ab0ca9f306c820aa1bef9c35fd0a8a9af558672d8a1e","2026-03-30")}
MA=Path("MA/dev.parquet")
MA_HASH="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
CODE=re.compile(r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})\Z")
REQ={"updateDate","code","industry","industryClassification"}
def write(n,a):
    p=OUT/n;p.write_text(json.dumps(a,ensure_ascii=False,indent=2),encoding="utf-8")
def rank(anchor,kind,item):
    return hashlib.sha256(("FDT-H04-PANELQA-01:"+anchor+":"+kind+":"+item).encode()).hexdigest()
def norm(s):
    m=re.match(r"^\s*([A-Z])(?:[A-Z])?(\d{2})(?!\d)",s)
    return m.group(1)+m.group(2) if m else None
def fullmap(bs,d):
    rs=bs.query_stock_industry(date=d)
    if rs.error_code!="0":raise ValueError("SOURCE_QUERY_FAILED")
    if not REQ.issubset(rs.fields):raise ValueError("SOURCE_SCHEMA_MISMATCH")
    rows=[];n=0
    while rs.error_code=="0" and rs.next():
        n+=1
        if n>12000:raise ValueError("SOURCE_ROW_LIMIT")
        v=rs.get_row_data()
        if len(v)!=len(rs.fields):raise ValueError("SOURCE_ROW_SHAPE")
        x=dict(zip(rs.fields,v))
        if CODE.fullmatch(x["code"]):rows.append(x)
    if rs.error_code!="0":raise ValueError("SOURCE_STREAM_FAILURE")
    tup=sorted((r["code"],r["industry"],r["industryClassification"]) for r in rows)
    digest=hashlib.sha256(json.dumps(tup,ensure_ascii=False,separators=(",",":")).encode()).hexdigest()
    if digest!=S[d][0]:raise ValueError("SOURCE_DIGEST_CHANGED")
    if len(set(x["code"] for x in rows))!=len(rows):raise ValueError("DUPLICATE_CODE")
    dates={date.fromisoformat(x["updateDate"]) for x in rows}
    if dates!={date.fromisoformat(S[d][1])} or max(dates)>date.fromisoformat(d):raise ValueError("SOURCE_VERSION_MISMATCH")
    group={r["code"]:norm(r["industry"]) for r in rows if r["industryClassification"]=="证监会行业分类" and norm(r["industry"])}
    return group,digest,len(rows)
def select(con,anchor,groups):
    import numpy as np
    ds=[str(x[0])[:10] for x in con.execute("select distinct d from read_parquet(?) where d<=? order by d desc limit 20",[str(MA),anchor]).fetchall()][::-1]
    targets=con.execute("select min(d) from read_parquet(?) where d>? and d<='2026-09-24'",[str(MA),anchor]).fetchone()
    if len(ds)!=20 or ds[-1]!=anchor or targets[0] is None:raise ValueError("CALENDAR_MISSING")
    target=str(targets[0])[:10]
    if not anchor<target<="2026-09-24":raise ValueError("TARGET_BOUNDARY")
    p=con.execute("""select code,avg(amt) adv from read_parquet(?) where d between ? and ?
    and ts=1 and st=0 and op>0 and cl>0 and pc>0 and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0
    and regexp_full_match(code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}') group by code having count(*)=20 and count(distinct d)=20 order by adv,code""",[str(MA),ds[0],ds[-1]]).df()
    if not p.code.is_unique:raise ValueError("UNIVERSE_DUPLICATES")
    p["industry"]=p.code.map(groups);mapped=p.dropna(subset=["industry"]).copy().reset_index(drop=True)
    cov=len(mapped)/len(p) if len(p) else 0
    if len(p)<1000 or cov<.90:raise ValueError("INSUFFICIENT_PIT_JOIN")
    mapped["quartile"]=0
    for q,idx in enumerate(np.array_split(np.arange(len(mapped)),4),1):mapped.loc[idx,"quartile"]=q
    eligible=[g for g,df in mapped.groupby("industry") if len(df)>=20 and df.quartile.nunique()==4]
    selected=sorted(eligible,key=lambda g:rank(anchor,"sector",g))[:4]
    if len(selected)!=4:raise ValueError("INSUFFICIENT_GROUPS")
    members={r.code:(r.industry,int(r.quartile)) for r in mapped.itertuples()}
    planned=[];used=set()
    def choose(pool,k,kind):
        a=sorted([c for c in pool if c not in used],key=lambda c:rank(anchor,kind,c))[:k]
        if len(a)!=k:raise ValueError("PANEL_SUPPORT")
        used.update(a);return a
    def add(code,role):
        g,q=members[code];planned.append(dict(anchor=anchor,date=target,code=code,industry=g,quartile=q,role=role))
    for g in selected:
        sector=mapped[mapped.industry==g]
        for q in range(1,5):
            for c in choose(sector[sector.quartile==q].code,1,"peer:"+g+":"+str(q)):add(c,"PEER")
        for c in choose(sector.code,1,"peer-extra:"+g):add(c,"PEER")
    for q in range(1,5):
        for c in choose(mapped[mapped.quartile==q].code,4,"market:"+str(q)):add(c,"MARKET")
    breadth=len(set(x["industry"] for x in planned if x["role"]=="MARKET"))
    if len(planned)!=36 or breadth<8:raise ValueError("MARKET_BREADTH")
    return planned,dict(anchor=anchor,date=target,universe_eligible=len(p),universe_mapped=len(mapped),membership_coverage=cov,eligible_groups=len(eligible),peer_group_count=4,market_group_count=breadth,planned=36)
def main():
    import baostock as bs,duckdb
    assert norm("CH38电气机械")=="C38" and norm("I64互联网")=="I64"
    with MA.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=MA_HASH:raise ValueError("MA_DIGEST_MISMATCH")
    con=duckdb.connect()
    login=bs.login()
    if login.error_code!="0":
        write("login.json",{"status":"LOGIN_FAILED","provider_error_code":str(login.error_code)});return
    try:
        for d in S:
            try:
                groups,digest,n=fullmap(bs,d)
                panel,r=select(con,d,groups)
                path=OUT/("panel_"+d+".csv")
                with path.open("w",newline="") as f:
                    w=csv.DictWriter(f,fieldnames=list(panel[0]));w.writeheader();w.writerows(panel)
                r.update(status="PIT_JOIN_DESIGN_PASS",source_mapping_sha256=digest,source_rows=n,manifest_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),qualified=True)
            except Exception as e:
                r={"anchor":d,"status":"PIT_JOIN_OR_DESIGN_FAIL","qualified":False,"reason":str(e) if isinstance(e,ValueError) and re.fullmatch("[A-Z_]+",str(e)) else type(e).__name__}
            write("join_"+d+".json",r);print("H04_PIT_JOIN",json.dumps(r,ensure_ascii=False),flush=True)
            if not r["qualified"]:break
    finally:bs.logout()
if __name__=="__main__":main()
