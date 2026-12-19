"""Restricted to metadata. No trade/quote rows, no secret in output."""
import io,os,json,re,hashlib,csv
from pathlib import Path
from urllib.parse import quote,urlparse,urljoin
import requests,pyarrow.parquet as pq
OUT=Path("evidence")
REPO="venvoo/china-a-share-l2-level2-limit-order-book-tick-data"
REV="b7038bf903882e086f214ee3210af9a685d16e77"
D=json.loads((OUT/"anchors.json").read_text()) if (OUT/"anchors.json").exists() else []
SPEC={"行情.parquet":{"wind_code","date","time","cum_volume","cum_amount"},
      "逐笔成交.parquet":{"wind_code","date","time","trade_id","trade_code","bs_flag","price","volume","ask_order_id","bid_order_id"}}
token=os.environ.get("HF_TOKEN","")
class Gate(Exception):pass
class Remote(io.RawIOBase):
    def __init__(self,day,name,size,budget):
        self.url="https://huggingface.co/datasets/"+REPO+"/resolve/"+REV+"/"+day+"/"+quote(name)
        self.size=size;self.pos=0;self.b=budget;self.s=requests.Session();self.s.trust_env=False
    def readable(self):return True
    def seekable(self):return True
    def tell(self):return self.pos
    def seek(self,o,whence=0):
        p=o if whence==0 else self.pos+o if whence==1 else self.size+o
        if p<0:raise Gate("NEGATIVE_SEEK")
        self.pos=p;return p
    def read(self,n=-1):
        if n<0:raise Gate("UNBOUNDED_READ")
        n=min(n,max(0,self.size-self.pos))
        if not n:return b""
        if n>32*1024**2 or self.b["bytes"]+n>64*1024**2:raise Gate("BYTE_BUDGET")
        start=self.pos;end=start+n-1;u=self.url
        for _ in range(8):
            if self.b["requests"]>=1000:raise Gate("REQUEST_BUDGET")
            self.b["requests"]+=1
            pp=urlparse(u)
            if pp.scheme!="https" or pp.username or pp.password:raise Gate("UNSAFE_REDIRECT")
            h={"Range":f"bytes={start}-{end}","Accept-Encoding":"identity"}
            if pp.netloc=="huggingface.co":h["Authorization"]="Bearer "+token
            with self.s.get(u,headers=h,allow_redirects=False,stream=True,timeout=(10,30)) as r:
                if r.status_code in (301,302,303,307,308):
                    u=urljoin(u,r.headers.get("Location",""));continue
                if r.status_code!=206:raise Gate("HTTP_"+str(r.status_code))
                if r.headers.get("Content-Range")!=f"bytes {start}-{end}/{self.size}" or r.headers.get("Content-Encoding","identity")!="identity":raise Gate("RANGE_OR_ENCODING_MISMATCH")
                b=r.raw.read(n+1);self.b["bytes"]+=len(b)
                if len(b)!=n:raise Gate("LENGTH_MISMATCH")
                self.pos+=n;return b
        raise Gate("REDIRECT_LIMIT")
    def close(self):
        self.s.close();super().close()
def sizes(day):
    assert re.fullmatch(r"\d{8}",day) and day<="20260924"
    u="https://huggingface.co/api/datasets/"+REPO+"/tree/"+REV+"/"+day
    with requests.get(u,headers={"Authorization":"Bearer "+token},allow_redirects=False,stream=True,timeout=(10,30)) as r:
        if r.status_code!=200:raise Gate("TREE_HTTP_"+str(r.status_code))
        b=r.raw.read(262145)
        if len(b)>262144:raise Gate("TREE_OVERSIZE")
    return {x["path"].split("/")[-1]:int(x["size"]) for x in json.loads(b) if x.get("type")=="file" and x["path"].startswith(day+"/")}
def simple(v):
    return v.decode("ascii") if isinstance(v,bytes) else str(v)
def metadata(day,name,size,syms,budget):
    with Remote(day,name,size,budget) as f:
        f.seek(-8,2)
        if f.read(8)[-4:]!=b"PAR1":raise Gate("NOT_PARQUET")
        p=pq.ParquetFile(f,pre_buffer=False)
        if not SPEC[name]<=set(p.schema_arrow.names):raise Gate("MISSING_SCHEMA_FIELDS")
        if p.metadata.num_rows<1:raise Gate("EMPTY_FILE")
        ci=p.schema.names.index("wind_code");di=p.schema.names.index("date");hits=set()
        for k in range(p.metadata.num_row_groups):
            rg=p.metadata.row_group(k)
            s=rg.column(ci).statistics;d=rg.column(di).statistics
            if s is None or not s.has_min_max or d is None or not d.has_min_max:raise Gate("UNINDEXED_ROW_GROUP")
            if int(d.min)!=int(day) or int(d.max)!=int(day):raise Gate("DATE_STAT_MISMATCH")
            low= simple(s.min);high=simple(s.max)
            if low>high:raise Gate("INVALID_SYMBOL_RANGE")
            for code in syms:
                prefix=code.split(".")[1];upper=f"{int(prefix)+1:06d}"
                if high>=prefix and low<upper:hits.add(code)
        # Only row group range intersection. It cannot establish presence or session coverage.
        return {"row_groups":p.metadata.num_row_groups,"metadata_rows":p.metadata.num_rows,
                "candidate_codes":len(hits),"planned_codes":len(syms),"qualified":hits==syms}
def write(n,a):
    (OUT/n).write_text(json.dumps(a,ensure_ascii=False,indent=2),encoding="utf-8")
def main():
    if not token:
        write("meta_status.json",{"status":"MISSING_SECRET"});return
    for a in D:
        rp=OUT/("join_"+a+".json");mp=OUT/("panel_"+a+".csv")
        if not rp.exists() or not mp.exists():break
        r=json.loads(rp.read_text())
        if not r["qualified"]:break
        if hashlib.sha256(mp.read_bytes()).hexdigest()!=r["manifest_sha256"]:raise Gate("MANIFEST_MISMATCH")
        rows=list(csv.DictReader(mp.open()));syms={x["code"] for x in rows}
        assert len(rows)==len(syms)==36 and {x["date"] for x in rows}=={r["date"]}
        day=r["date"].replace("-","");budget={"bytes":0,"requests":0};out={"anchor":a,"date":r["date"],"qualified":False}
        try:
            fs=sizes(day);by_file={}
            for name in SPEC:
                if name not in fs:raise Gate("MISSING_FILE")
                by_file[name]=metadata(day,name,fs[name],syms,budget)
            out.update(status="METADATA_READ",file_gates=by_file,qualified=all(x["qualified"] for x in by_file.values()))
        except Exception as e:
            out.update(status="METADATA_FAILED",reason=str(e) if isinstance(e,Gate) else type(e).__name__)
        out.update(transport=budget,l2_rows_read=0)
        write("meta_"+a+".json",out);print("H04_PANEL_META",json.dumps(out,ensure_ascii=False),flush=True)
        if not out["qualified"]:break
if __name__=="__main__":main()
