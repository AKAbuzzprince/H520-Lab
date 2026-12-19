"""Public tutorial source qualification only. No return, signal, or reconstructed book."""
import csv,io,json,hashlib,zipfile,re,tempfile
from pathlib import Path,PurePosixPath
from collections import Counter,defaultdict
from urllib.parse import urlparse,urljoin
import requests
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
HOSTS={"www.dolphindb.cn","cdn.dolphindb.cn","dolphindb.cn","docs.dolphindb.cn"}
URLS={"three_stream":"https://www.dolphindb.cn/downloads/docs/appendices_market_replay_bp_data.zip",
      "orders2022":"https://cdn.dolphindb.cn/zh/tutorials/script/orderBookSnapshotEngine/orders.zip",
      "trades2022":"https://cdn.dolphindb.cn/zh/tutorials/script/orderBookSnapshotEngine/trans.zip"}
MAX_COMPRESSED=128*1024**2;MAX_UNCOMPRESSED=384*1024**2;MAX_ROWS=3000000
class Gate(Exception):pass
def write(n,v):
    (OUT/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf-8")
def public_download(key,path):
    url=URLS[key];n=0;h=hashlib.sha256()
    with requests.Session() as session:
        for i in range(4):
            u=urlparse(url)
            if u.scheme!="https" or u.hostname not in HOSTS or u.port not in (None,443) or u.username or u.password:raise Gate("REDIRECT_NOT_ALLOWLISTED")
            with session.get(url,stream=True,allow_redirects=False,timeout=(10,30),headers={"Accept-Encoding":"identity"}) as r:
                if r.status_code in (301,302,303,307,308):
                    url=urljoin(url,r.headers.get("Location",""));continue
                if r.status_code!=200:raise Gate("HTTP_"+str(r.status_code))
                if int(r.headers.get("Content-Length","0"))>MAX_COMPRESSED:raise Gate("COMPRESSED_BYTE_BUDGET")
                with path.open("wb") as f:
                    for b in r.iter_content(1<<20):
                        n+=len(b)
                        if n>MAX_COMPRESSED:raise Gate("COMPRESSED_BYTE_BUDGET")
                        h.update(b);f.write(b)
                return {"url":URLS[key],"final_host":u.hostname,"bytes":n,"sha256":h.hexdigest(),"http_status":200}
    raise Gate("REDIRECT_LIMIT")
def date_token(s):
    s=s.strip()
    if not re.fullmatch(r"\d{4}[-.]?\d{2}[-.]?\d{2}",s):raise Gate("UNEXPECTED_DATE_FORMAT")
    d=re.sub(r"[-.]","",s)
    if d>"20260924":raise Gate("SEALED_DATE_STOP")
    return d
def time_token(s):
    v=s.strip()
    if re.fullmatch(r"\d{1,9}",v):
        x=v.zfill(9);h,m,sec,ms=map(int,(x[:2],x[2:4],x[4:6],x[6:]))
    else:
        p=re.fullmatch(r"(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d{1,3}))?",v)
        if not p:raise Gate("UNEXPECTED_TIME_FORMAT")
        h,m,sec=map(int,p.groups()[:3]);ms=int((p.group(4) or "").ljust(3,"0"))
    if h>23 or m>59 or sec>59:raise Gate("INVALID_TIME")
    return ((h*60+m)*60+sec)*1000+ms
def classify_symbol(s):
    # Explicit exchange suffix is preferred; bare equity prefix is only a candidate.
    s=s.strip().upper()
    if re.fullmatch(r"\d{6}\.(SZ|XSHE)",s):return "SZ_EXPLICIT"
    if re.fullmatch(r"\d{6}\.(SH|XSHG)",s):return "SH_EXPLICIT"
    if re.fullmatch(r"[03]\d{5}",s):return "SZ_PREFIX_CANDIDATE"
    if re.fullmatch(r"6\d{5}",s):return "SH_PREFIX_CANDIDATE"
    return "OTHER_OR_UNKNOWN"
REQ={"order":["SecurityID","MDDate","MDTime","ApplSeqNum","ChannelNo","OrderType","OrderBSFlag","OrderPrice","OrderQty"],
     "trade":["SecurityID","MDDate","MDTime","ApplSeqNum","ChannelNo","TradeType","TradeBuyNo","TradeSellNo","TradePrice","TradeQty"],
     "snapshot":["SecurityID","MDDate","MDTime","BuyPriceQueue","BuyOrderQtyQueue","SellPriceQueue","SellOrderQtyQueue"]}
EXPECTED_NAMES={"order.csv":"order","orders.csv":"order","transaction.csv":"trade","trans.csv":"trade","snapshot.csv":"snapshot"}
def inspect_file(z,info,role,period):
    m={"role":role,"member":PurePosixPath(info.filename).name,"uncompressed_bytes":info.file_size,"compressed_bytes":info.compress_size}
    keys=Counter();times={};missing=Counter();sources=Counter();columns=None
    # Only structural fields. Price/queue columns checked for presence, never used for outcomes.
    with z.open(info) as f:
        with io.TextIOWrapper(f,encoding="utf-8-sig",newline="") as st:
            rr=csv.DictReader(st);columns=rr.fieldnames
            if columns is None or len(set(columns))!=len(columns):raise Gate("AMBIGUOUS_HEADER")
            absent=sorted(set(REQ[role])-set(columns))
            m.update(columns=columns,missing_required_fields=absent)
            if absent:return m,{},{}
            for i,r in enumerate(rr,1):
                if i>MAX_ROWS:raise Gate("ROW_BUDGET")
                d=date_token(r["MDDate"])
                if not d.startswith(period):raise Gate("DATE_OUTSIDE_DOCUMENTED_TUTORIAL_PERIOD")
                s=r["SecurityID"].strip();tm=time_token(r["MDTime"])
                if not s:raise Gate("EMPTY_SYMBOL")
                k=(d,s);keys[k]+=1
                if k not in times:times[k]=[tm,tm]
                else:times[k]=[min(times[k][0],tm),max(times[k][1],tm)]
                # Keep only availability counts, not price, size or sequence values.
                for c in ("ApplSeqNum","ChannelNo","DataTimestamp","TradingPhaseCode","ExchangeDate","ExchangeTime","Exchanime"):
                    if c in columns and (r[c] is None or not r[c].strip()):missing[c]+=1
                if "SecurityIDSource" in columns:sources[r["SecurityIDSource"].strip()]+=1
    m.update(rows=sum(keys.values()),stock_days=len(keys),dates=sorted({k[0] for k in keys}),
             symbol_kind_counts=dict(Counter(classify_symbol(k[1]) for k in keys)),security_source_value_counts=dict(sources),
             missing_structural_values=dict(missing),receive_timestamp_column_present="DataTimestamp" in columns)
    return m,keys,times
def inspect_archive(key,path,period):
    meta=public_download(key,path)
    reports={};keys={};times={}
    with zipfile.ZipFile(path) as z:
        members=[info for info in z.infolist() if not info.is_dir()]
        if len(members)>100 or sum(i.file_size for i in members)>MAX_UNCOMPRESSED:raise Gate("UNCOMPRESSED_BUDGET")
        meta["archive_member_count"]=len(members)
        for info in members:
            role=EXPECTED_NAMES.get(PurePosixPath(info.filename).name.casefold())
            if role is None:continue
            if role in reports:raise Gate("AMBIGUOUS_FILE_ROLE")
            if info.flag_bits&1:raise Gate("ENCRYPTED_MEMBER")
            reports[role],keys[role],times[role]=inspect_file(z,info,role,period)
    meta["files"]=reports
    return meta,keys,times
def compare(keys,times):
    three=set(keys.get("order",{}))&set(keys.get("trade",{}))&set(keys.get("snapshot",{}))
    two=set(keys.get("order",{}))&set(keys.get("trade",{}))
    sz=[k for k in three if classify_symbol(k[1])=="SZ_EXPLICIT"]
    # A matching day and broad time extent are only candidate support, not completeness or as-of comparability.
    broad=[k for k in sz if all(times[r][k][0]<=34200000 and times[r][k][1]>=53820000 for r in ("order","trade","snapshot"))]
    return {"paired_order_trade_stock_days":len(two),"three_stream_stock_days":len(three),
            "three_stream_explicit_sz_stock_days":len(sz),"three_stream_explicit_sz_broad_time_extent":len(broad),
            "three_stream_prefix_only_candidate_stock_days":sum(classify_symbol(k[1])=="SZ_PREFIX_CANDIDATE" for k in three),
            "three_stream_dates":sorted({k[0] for k in three})}
def main():
    assert date_token("2021.12.01")=="20211201" and time_token("9:30:00.000")==34200000 and time_token("93000000")==34200000
    out={};stop=None;two_keys={};two_times={}
    with tempfile.TemporaryDirectory() as d:
        for key,period in [("three_stream","202112"),("orders2022","20220601"),("trades2022","20220601")]:
            if stop:break
            path=Path(d)/(key+".zip")
            try:
                meta,keys,times=inspect_archive(key,path,period)
                meta["status"]="PUBLIC_ARCHIVE_PARSED"
                if key=="three_stream":meta["alignment"]=compare(keys,times)
                else:two_keys.update(keys);two_times.update(times)
                out[key]=meta
            except Exception as e:
                reason=str(e) if isinstance(e,Gate) else type(e).__name__
                out[key]={"url":URLS[key],"status":"NOT_QUALIFIED_SOURCE","reason":reason}
                if reason in ("HTTP_401","HTTP_403","HTTP_429","SEALED_DATE_STOP"):stop=reason
            finally:path.unlink(missing_ok=True)
            write(key+".json",out[key]);print("G0_PUBLIC_SOURCE",json.dumps({"source":key,**out[key]},ensure_ascii=False),flush=True)
    pair=compare(two_keys,two_times)
    primary=out.get("three_stream",{}).get("alignment",{})
    g={"status":"CANDIDATE_THREE_STREAM_METADATA_ONLY" if primary.get("three_stream_explicit_sz_stock_days",0)>0 else
                "PARTIAL_ORDER_TRADE_SOURCE_ONLY" if pair["paired_order_trade_stock_days"]>0 else "NO_QUALIFIED_NEW_SOURCE",
       "three_stream":primary,"tutorial_2022":pair,"source_attempts":len(out),"stop":stop,
       "g0_reopened":False,"snapshot_replay_comparability_verified":False,"hypothesis_predictions_tested":0,"raw_persisted":False}
    write("gate.json",g);print("G0_SOURCE_GATE",json.dumps(g,ensure_ascii=False),flush=True)
if __name__=="__main__":main()
