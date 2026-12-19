import re, json, csv, hashlib, sys
from collections import Counter
from datetime import date
from pathlib import Path
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
MA=Path("MA/dev.parquet")
MA_HASH="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
CODE=re.compile(r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})\Z")
REQ={"updateDate","code","industry","industryClassification"}
def write(n,a):
    p=OUT/n;p.write_text(json.dumps(a,ensure_ascii=False,indent=2),encoding="utf-8")
def rank(anchor,kind,item):
    return hashlib.sha256(("FDT-H04-PEER02:"+anchor+":"+kind+":"+item).encode()).hexdigest()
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
    if len(rows)<4000:raise ValueError("SOURCE_COUNT_INSUFFICIENT")
    if len(set(x["code"] for x in rows))!=len(rows):raise ValueError("DUPLICATE_CODE")
    dates={date.fromisoformat(x["updateDate"]) for x in rows}
    if len(dates)!=1 or max(dates)>date.fromisoformat(d):raise ValueError("SOURCE_VERSION_MISMATCH")
    group={r["code"]:norm(r["industry"]) for r in rows if r["industryClassification"]=="证监会行业分类" and norm(r["industry"])}
    if len(group)/len(rows)<.90:raise ValueError("SOURCE_COVERAGE_INSUFFICIENT")
    return group,digest,len(rows),str(next(iter(dates)))
def select(con,anchor,groups,excluded):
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
    pool=mapped[~mapped.code.isin(excluded)].copy()
    eligible=[g for g,df in pool.groupby("industry") if len(df)>=20 and df.quartile.nunique()==4]
    selected=sorted(eligible,key=lambda g:rank(anchor,"sector",g))[:4]
    if len(selected)!=4:raise ValueError("INSUFFICIENT_GROUPS")
    members={r.code:(r.industry,int(r.quartile)) for r in pool.itertuples()}
    planned=[];used=set()
    def choose(pool,k,kind):
        a=sorted([c for c in pool if c not in used],key=lambda c:rank(anchor,kind,c))[:k]
        if len(a)!=k:raise ValueError("PANEL_SUPPORT")
        used.update(a);return a
    def add(code,role):
        g,q=members[code];planned.append(dict(anchor=anchor,date=target,code=code,industry=g,quartile=q,role=role))
    for g in selected:
        sector=pool[pool.industry==g]
        for q in range(1,5):
            for c in choose(sector[sector.quartile==q].code,1,"peer:"+g+":"+str(q)):add(c,"PEER")
        for c in choose(sector.code,1,"peer-extra:"+g):add(c,"PEER")
    for q in range(1,5):
        for c in choose(pool[pool.quartile==q].code,4,"market:"+str(q)):add(c,"MARKET")
    breadth=len(set(x["industry"] for x in planned if x["role"]=="MARKET"))
    if len(planned)!=36 or breadth<8:raise ValueError("MARKET_BREADTH")
    return planned,dict(anchor=anchor,date=target,universe_eligible=len(p),universe_mapped=len(mapped),membership_coverage=cov,selection_pool=len(pool),eligible_groups=len(eligible),peer_group_count=4,market_group_count=breadth,planned=36)

FIXED={"sz.002233","sh.603790","sh.600970","sh.601616","sh.603005","sh.605399","sz.001306","sz.002131","sz.002267","sz.002773","sh.600326","sh.600327","sh.600826","sh.601600","sh.601606","sh.603506","sz.002004","sz.002507"}
PREV=["2023-04-03","2024-08-01","2025-05-06","2026-04-01"]
OLD_DATES={"2023-04-04","2024-08-02","2025-05-07","2026-04-02"}
ARCHIVES=["fir04","fir05","liq01","liq02","liq03","res01","res02","persist01","persist02","turn01","lead01","obs01","tick01","tick02","xs","ord","brd"]
def verified_file(p,fn):
    lines=(p/"SHA256SUMS.txt").read_text().splitlines()
    h=[l.split()[0] for l in lines if l.split()[-1] in (fn,"./"+fn)]
    assert len(h)==1 and hashlib.sha256((p/fn).read_bytes()).hexdigest()==h[0]
    return p/fn
def exclusions():
    previous=set(FIXED);counts={}
    for n in ARCHIVES:
        path=verified_file(Path("exclusions")/n,"manifest.csv")
        codes={r["code"] for r in csv.DictReader(path.open())}
        assert all(CODE.fullmatch(c) for c in codes) and codes
        counts[n]=len(codes);previous.update(codes)
    assert len(previous)==354,"EARLIER_MANIFEST_SET_MISMATCH"
    dset=set();counts["earlier_union"]=len(previous)
    for a in PREV:
        p=verified_file(Path("discovery"),"panel_"+a+".csv")
        rows=list(csv.DictReader(p.open()));assert len(rows)==36
        dset.update(r["code"] for r in rows)
    counts["discovery_union"]=len(dset)
    previous.update(dset);counts["total_excluded"]=len(previous)
    write("exclusion_counts.json",counts);return previous
def targeted(bs,code,d,industry,version):
    rs=bs.query_stock_industry(code=code,date=d)
    if rs.error_code!="0" or not REQ.issubset(rs.fields):raise ValueError("TARGETED_QUERY_FAILED")
    rows=[]
    while rs.error_code=="0" and rs.next():
        v=rs.get_row_data()
        if len(v)!=len(rs.fields) or len(rows)>=2:raise ValueError("TARGETED_ROW_SHAPE")
        rows.append(dict(zip(rs.fields,v)))
    if rs.error_code!="0" or len(rows)!=1:raise ValueError("TARGETED_NOT_EXACT_ONE")
    r=rows[0]
    if r["code"]!=code or r["updateDate"]!=version or r["industryClassification"]!="证监会行业分类" or norm(r["industry"])!=industry:
        raise ValueError("SELECTED_MEMBERSHIP_MISMATCH")
def main():
    import baostock as bs,duckdb
    with MA.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=MA_HASH:raise ValueError("MA_DIGEST_MISMATCH")
    con=duckdb.connect();excluded=exclusions();oldset=set(excluded)
    anchors=[]
    for y in range(2023,2027):
        a=con.execute("select min(d) from read_parquet(?) where d>=? and d<='2026-09-24'",[str(MA),f"{y}-08-15"]).fetchone()[0]
        a=str(a)[:10];assert a.startswith(f"{y}-08")
        anchors.append(a)
    assert len(set(anchors))==4
    write("anchors.json",anchors)
    login=bs.login()
    if login.error_code!="0":
        write("login.json",{"status":"LOGIN_FAILED","provider_error_code":str(login.error_code)});return
    try:
        for d in anchors:
            try:
                groups,digest,n,ver=fullmap(bs,d)
                panel,r=select(con,d,groups,excluded)
                assert r["date"] not in OLD_DATES and r["date"]<="2026-09-24"
                codes={x["code"] for x in panel}
                assert len(codes)==36 and not codes&excluded
                for x in panel:targeted(bs,x["code"],d,x["industry"],ver)
                path=OUT/("panel_"+d+".csv")
                with path.open("w",newline="") as f:
                    w=csv.DictWriter(f,fieldnames=list(panel[0]));w.writeheader();w.writerows(panel)
                r.update(status="PIT_JOIN_DESIGN_PASS",source_mapping_sha256=digest,source_rows=n,source_version=ver,
                         targeted_membership_confirmed=36,manifest_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),qualified=True)
                excluded.update(codes)
            except Exception as e:
                r={"anchor":d,"status":"PIT_JOIN_OR_DESIGN_FAIL","qualified":False,"reason":str(e) if isinstance(e,ValueError) and re.fullmatch("[A-Z_]+",str(e)) else type(e).__name__}
            write("join_"+d+".json",r);print("PEER02_PIT_JOIN",json.dumps(r,ensure_ascii=False),flush=True)
            if not r["qualified"]:break
    finally:bs.logout()
    write("independence.json",{"original_exclusion_count":len(oldset),"new_distinct_selected":len(excluded-oldset),"old_overlap":0})
if __name__=="__main__":main()
