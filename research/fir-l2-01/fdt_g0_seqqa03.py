"""Public source forensics: bounded archive range inspection and independent sequence ledger QA."""
import io,csv,json,re,hashlib,zipfile,tempfile
from pathlib import Path,PurePosixPath
from urllib.parse import urlparse,urljoin
from collections import Counter,defaultdict
from decimal import Decimal
import requests
from fdt_g0_sourceqa02 import (OUT,HOSTS,URLS,REQ,EXPECTED_NAMES,Gate,write,date_token,time_token,classify_symbol,public_download,inspect_file,compare,MAX_COMPRESSED,MAX_UNCOMPRESSED)
ACCESS={"HTTP_401","HTTP_403","HTTP_429","SEALED_DATE_STOP"}
BLOCK=1<<20
MAX_PREFIX=20000
class PublicRemote(io.RawIOBase):
    def __init__(self):
        super().__init__();self.s=requests.Session();self.url=URLS["three_stream"];self.pos=0;self.cache=None;self.bytes=0;self.requests=0;self.receipts=[]
        try:
            for _ in range(4):
                u=urlparse(self.url)
                if u.scheme!="https" or u.hostname not in HOSTS or u.port not in (None,443) or u.username or u.password:raise Gate("UNSAFE_REDIRECT")
                self.requests+=1
                with self.s.get(self.url,headers={"Range":"bytes=0-0","Accept-Encoding":"identity"},stream=True,allow_redirects=False,timeout=(10,30)) as r:
                    if r.status_code in (301,302,303,307,308):
                        self.url=urljoin(self.url,r.headers.get("Location",""));continue
                    if r.status_code==200:raise Gate("RANGE_IGNORED_NO_BODY_READ")
                    if r.status_code!=206:raise Gate("HTTP_"+str(r.status_code))
                    m=re.fullmatch(r"bytes 0-0/(\d+)",r.headers.get("Content-Range",""))
                    if not m:raise Gate("CONTENT_RANGE_MISMATCH")
                    self.size=int(m.group(1));self.etag=r.headers.get("ETag");self.modified=r.headers.get("Last-Modified")
                    if not self.etag and not self.modified:raise Gate("NO_SOURCE_VALIDATOR")
                    if r.headers.get("Content-Encoding","identity")!="identity":raise Gate("ENCODING_MISMATCH")
                    b=r.raw.read(2);self.bytes+=len(b)
                    if len(b)!=1:raise Gate("INITIAL_RANGE_LENGTH")
                    self.receipts.append({"start":0,"end":0,"sha256":hashlib.sha256(b).hexdigest()})
                    return
            raise Gate("REDIRECT_LIMIT")
        except Exception:
            self.s.close();raise
    def readable(self):return True
    def seekable(self):return True
    def tell(self):return self.pos
    def seek(self,off,whence=0):
        p=off if whence==0 else self.pos+off if whence==1 else self.size+off
        if p<0:raise Gate("NEGATIVE_SEEK")
        self.pos=p;return p
    def chunk(self,start):
        end=min(start+BLOCK,self.size)-1;n=end-start+1
        if self.bytes+n>MAX_COMPRESSED or self.requests>=512:raise Gate("RANGE_READ_BUDGET")
        h={"Range":f"bytes={start}-{end}","Accept-Encoding":"identity"}
        if self.etag and not self.etag.startswith("W/"):h["If-Match"]=self.etag
        elif self.modified:h["If-Unmodified-Since"]=self.modified
        self.requests+=1
        with self.s.get(self.url,headers=h,stream=True,allow_redirects=False,timeout=(10,30)) as r:
            if r.status_code==200:raise Gate("RANGE_IGNORED_NO_BODY_READ")
            if r.status_code!=206:raise Gate("HTTP_"+str(r.status_code))
            if r.headers.get("Content-Range")!=f"bytes {start}-{end}/{self.size}":raise Gate("CONTENT_RANGE_MISMATCH")
            if self.etag and r.headers.get("ETag")!=self.etag:raise Gate("ETAG_CHANGED")
            if self.modified and r.headers.get("Last-Modified")!=self.modified:raise Gate("LAST_MODIFIED_CHANGED")
            if r.headers.get("Content-Encoding","identity")!="identity":raise Gate("ENCODING_MISMATCH")
            b=r.raw.read(n+1);self.bytes+=len(b)
            if len(b)!=n:raise Gate("RANGE_LENGTH_MISMATCH")
        self.receipts.append({"start":start,"end":end,"sha256":hashlib.sha256(b).hexdigest()});self.cache=(start,b)
    def read(self,n=-1):
        remaining=max(0,self.size-self.pos)
        n=remaining if n<0 else min(n,remaining)
        if n>8*1024**2:raise Gate("SINGLE_RANGE_READ_LIMIT")
        out=bytearray()
        while n:
            start=self.pos//BLOCK*BLOCK
            if self.cache is None or self.cache[0]!=start:self.chunk(start)
            b=self.cache[1];offset=self.pos-start;k=min(n,len(b)-offset)
            if k<=0:raise Gate("CACHE_INVARIANT")
            out.extend(b[offset:offset+k]);self.pos+=k;n-=k
        return bytes(out)
    def close(self):
        self.s.close();super().close()
def prefix_inspect(z,info,role):
    keys=Counter();columns=None;n=0
    with z.open(info) as f:
        with io.TextIOWrapper(f,encoding="utf-8-sig",newline="") as st:
            rr=csv.DictReader(st);columns=rr.fieldnames
            if columns is None or len(columns)!=len(set(columns)):raise Gate("AMBIGUOUS_HEADER")
            missing=sorted(set(REQ[role])-set(columns))
            if not missing:
                for _ in range(MAX_PREFIX):
                    r=next(rr,None)
                    if r is None:break
                    d=date_token(r["MDDate"])
                    if not d.startswith("202112"):raise Gate("DATE_OUTSIDE_DOCUMENTED_TUTORIAL_PERIOD")
                    s=r["SecurityID"].strip();time_token(r["MDTime"]);keys[(d,s)]+=1;n+=1
    return {"role":role,"columns":columns,"missing_required_fields":missing,"prefix_rows":n,"distinct_prefix_stock_days":len(keys),
            "prefix_dates":sorted({k[0] for k in keys}),"symbol_kind_counts":dict(Counter(classify_symbol(k[1]) for k in keys))},keys
def range_audit():
    remote=None;out={"url":URLS["three_stream"],"status":"RANGE_SOURCE_BLOCKED","full_archive_downloaded":False,
                     "metadata_only":True,"raw_persisted":False}
    try:
        remote=PublicRemote()
        with zipfile.ZipFile(remote) as z:
            members=[i for i in z.infolist() if not i.is_dir()]
            if len(members)>100:raise Gate("MEMBER_COUNT_LIMIT")
            out.update(archive_size=remote.size,etag=remote.etag,last_modified=remote.modified,
                       archive_members=[{"basename":PurePosixPath(i.filename).name,"compressed":i.compress_size,"uncompressed":i.file_size,"crc32":format(i.CRC,"08x")} for i in members])
            targets={}
            for info in members:
                role=EXPECTED_NAMES.get(PurePosixPath(info.filename).name.casefold())
                if role is None:continue
                if role in targets:raise Gate("AMBIGUOUS_FILE_ROLE")
                if info.flag_bits&1:raise Gate("ENCRYPTED_MEMBER")
                targets[role]=info
            if set(targets)!={"order","trade","snapshot"}:raise Gate("THREE_EXPECTED_MEMBERS_NOT_FOUND")
            # Choose full versus fixed prefix by sizes ONLY, before any row read.
            full=sum(i.compress_size for i in targets.values())<=100*1024**2 and sum(i.file_size for i in targets.values())<=MAX_UNCOMPRESSED
            out["read_mode"]="FULL_TARGET_FILES" if full else "FIXED_PREFIX_20000_EACH"
            files={};keys={};times={}
            for role in ("order","trade","snapshot"):
                info=targets[role]
                if full:files[role],keys[role],times[role]=inspect_file(z,info,role,"202112")
                else:files[role],keys[role]=prefix_inspect(z,info,role)
            out["files"]=files
            if full:out["alignment"]=compare(keys,times)
            else:
                common=set(keys["order"])&set(keys["trade"])&set(keys["snapshot"])
                out["prefix_alignment"]={"common_stock_days_in_prefix_only":len(common),"common_explicit_sz_prefix_stock_days":sum(classify_symbol(k[1])=="SZ_EXPLICIT" for k in common),
                                         "common_dates":sorted({k[0] for k in common})}
            out["status"]="FULL_TARGET_METADATA_COMPLETE" if full else "PREFIX_METADATA_ONLY"
    except Exception as e:out["reason"]=str(e) if isinstance(e,Gate) else type(e).__name__
    finally:
        if remote is not None:
            out["range_bytes"]=remote.bytes;out["range_requests"]=remote.requests;out["range_receipts"]=remote.receipts;remote.close()
    write("range_source.json",out);print("G0_RANGE_SOURCE",json.dumps({k:v for k,v in out.items() if k!="range_receipts"},ensure_ascii=False),flush=True)
    return out
def integer(s):
    try:
        x=Decimal(s)
        if not x.is_finite() or x!=x.to_integral_value():raise Gate("NONINTEGER_FIELD")
        return int(x)
    except Gate:raise
    except Exception:raise Gate("NUMBER_PARSE")
def px(s):
    try:
        x=Decimal(s)
        if not x.is_finite():raise Gate("NONFINITE_PRICE_FIELD")
        return x
    except Gate:raise
    except Exception:raise Gate("PRICE_PARSE")
def read_rows(path,member):
    with zipfile.ZipFile(path) as z:
        entries=[i for i in z.infolist() if not i.is_dir()]
        if len(entries)!=1 or PurePosixPath(entries[0].filename).name!=member or entries[0].file_size>MAX_UNCOMPRESSED:raise Gate("TUTORIAL_MEMBER_DRIFT")
        with z.open(entries[0]) as f:
            with io.TextIOWrapper(f,encoding="utf-8-sig",newline="") as st:
                yield from csv.DictReader(st)
def seq_audit():
    receipts={};out={"status":"SEQUENCE_QA_BLOCKED","raw_persisted":False,"no_price_outcome":True}
    expected={"orders2022":("205abd758bf1abffaf0b19f7cb61a685d328f1d063445ddd394976d204da95b9",365025,"orders.csv"),
              "trades2022":("f47cf626729dfadf9abeb1ab9ec6494b4a5c8a7d35e78ea927af4956bc24b99d",324007,"trans.csv")}
    try:
        with tempfile.TemporaryDirectory() as d:
            paths={}
            for name,(sha,rows,member) in expected.items():
                p=Path(d)/(name+".zip");rec=public_download(name,p);receipts[name]=rec
                if rec["sha256"]!=sha:raise Gate("TUTORIAL_SOURCE_HASH_DRIFT")
                paths[name]=p
            ledger={};seen=set();stats=defaultdict(Counter);events=defaultdict(list);channels_by_symbol=defaultdict(set)
            def key(r,c):
                d=date_token(r["MDDate"]);sym=r["SecurityID"].strip();t=time_token(r["MDTime"])
                if d!="20220601" or classify_symbol(sym)!="SZ_EXPLICIT":raise Gate("TUTORIAL_UNIVERSE_DRIFT")
                ch=integer(r["ChannelNo"]);s=integer(r["ApplSeqNum"])
                if ch<=0 or s<=0:raise Gate("NONPOSITIVE_MESSAGE_KEY")
                k=(d,ch,s);st=stats[sym];st[c+"_rows"]+=1;channels_by_symbol[sym].add(ch)
                if k in seen:st["duplicate_channel_sequence"]+=1
                seen.add(k);events[ch].append((s,t))
                for f in ("ReceiveDateTime","ArrivalDateTime"):
                    if not r.get(f,"").strip():st["missing_"+f]+=1
                return k,sym,t
            for r in read_rows(paths["orders2022"],"orders.csv"):
                k,sym,t=key(r,"orders");st=stats[sym];side=integer(r["OrderBSFlag"]);typ=integer(r["OrderType"]);qty=integer(r["OrderQty"]);p=px(r["OrderPrice"])
                if side not in (1,2) or typ not in (1,2,3) or qty<=0 or (typ==2 and p<=0):
                    st["invalid_original"]+=1;continue
                if k in ledger:st["duplicate_original"]+=1;continue
                ledger[k]=[sym,side,typ,qty,p,t,0]
            def consume(k,sym,t,ref,side,qty,tradeprice,fill):
                st=stats[sym];st["required_order_links"]+=1
                v=ledger.get((k[0],k[1],ref))
                if v is None or v[0]!=sym or v[1]!=side:
                    st["missing_or_wrong_symbol_side_link"]+=1;return
                st["matched_order_links"]+=1
                if ref>=k[2]:st["nonprior_exchange_sequence"]+=1
                if v[5]>t:st["later_exchange_timestamp"]+=1
                if v[5]==t and ref<k[2]:st["equal_timestamp_resolved_by_sequence"]+=1
                if fill and v[2]==2 and ((side==1 and tradeprice>v[4]) or (side==2 and tradeprice<v[4])):st["limit_price_violation"]+=1
                v[6]+=qty
            for r in read_rows(paths["trades2022"],"trans.csv"):
                k,sym,t=key(r,"trades");st=stats[sym];typ=integer(r["TradeType"]);qty=integer(r["TradeQty"]);bid=integer(r["TradeBuyNo"]);ask=integer(r["TradeSellNo"])
                if qty<=0 or typ not in (0,1) or min(bid,ask)<0:
                    st["invalid_trade_or_cancel"]+=1;continue
                if typ==0:
                    p=px(r["TradePrice"]);st["execution_rows"]+=1
                    if bid<=0 or ask<=0 or bid==ask or p<=0:st["invalid_trade_or_cancel"]+=1;continue
                    consume(k,sym,t,bid,1,qty,p,True);consume(k,sym,t,ask,2,qty,p,True)
                else:
                    st["cancel_rows"]+=1
                    if (bid>0)==(ask>0):st["invalid_trade_or_cancel"]+=1;continue
                    side=1 if bid>0 else 2;consume(k,sym,t,max(bid,ask),side,qty,None,False)
            for v in ledger.values():
                if v[6]>v[3]:stats[v[0]]["overconsumed_originals"]+=1
            assert len(stats)==5 and sum(s["orders_rows"] for s in stats.values())==365025 and sum(s["trades_rows"] for s in stats.values())==324007
            violations=["duplicate_channel_sequence","invalid_original","duplicate_original","invalid_trade_or_cancel","missing_or_wrong_symbol_side_link","nonprior_exchange_sequence","later_exchange_timestamp","limit_price_violation","overconsumed_originals"]
            results=[]
            for s,st in sorted(stats.items()):
                passed=all(st[k]==0 for k in violations) and st["required_order_links"]==st["matched_order_links"] and st["required_order_links"]>0
                results.append({"stock_day_fingerprint":hashlib.sha256(("20220601:"+s).encode()).hexdigest(),**dict(st),"channel_count":len(channels_by_symbol[s]),"qualified":passed})
            totals=Counter()
            for st in stats.values():totals.update(st)
            # Partial channel sample: numeric sequence gaps do NOT imply missing messages of these securities.
            channel_diag=[]
            for ch,ev in sorted(events.items()):
                ev.sort();channel_diag.append({"events":len(ev),"adjacent_sequence_time_regressions":sum(b[1]<a[1] for a,b in zip(ev,ev[1:])),
                    "adjacent_sequence_same_timestamp":sum(b[1]==a[1] for a,b in zip(ev,ev[1:])),
                    "numeric_sequence_gaps_in_partial_sample":sum(b[0]>a[0]+1 for a,b in zip(ev,ev[1:]))})
            out.update(status="PASS_INDEPENDENT_SEQUENCE_LIFECYCLE_ONLY" if all(r["qualified"] for r in results) else "SEQUENCE_LIFECYCLE_NOT_QUALIFIED",
                       stock_days=len(results),qualified_stock_days=sum(r["qualified"] for r in results),totals=dict(totals),channels=channel_diag,stock_day_receipts=results,
                       exact_order_trade_hash_match=True,independent_archived_snapshot=False,g0_reopened=False)
    except Exception as e:out["reason"]=str(e) if isinstance(e,Gate) else type(e).__name__
    out["source_receipts"]=receipts;write("sequence_qa.json",out);print("G0_SEQUENCE_QA",json.dumps({k:v for k,v in out.items() if k!="stock_day_receipts"},ensure_ascii=False),flush=True);return out
def main():
    a=range_audit()
    if a.get("reason") in ACCESS:
        b={"status":"NOT_ATTEMPTED_AFTER_ACCESS_OR_SEALED_STOP"}
    else:b=seq_audit()
    gate={"status":"ENGINEERING_QA_ONLY_G0_STILL_BLOCKED","range_status":a["status"],"sequence_status":b["status"],"g0_reopened":False,
          "hypothesis_outcomes_tested":0,"raw_persisted":False}
    write("gate.json",gate);print("G0_SEQQA03_GATE",json.dumps(gate),flush=True)
if __name__=="__main__":main()
