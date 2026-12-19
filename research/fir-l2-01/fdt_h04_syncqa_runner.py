import sys,re,json
from pathlib import Path
from contextlib import ExitStack
import numpy as np,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
import fdt_h04_measure_core as q
from fdt_h04_syncqa_manifest import block,write,OUT
ACCESS={"HTTP_401","HTTP_403","HTTP_429","TREE_HTTP_401","TREE_HTTP_403","TREE_HTTP_429"}
STOP=ACCESS|{"BYTE_BUDGET","REQUEST_BUDGET"}
# Same columns, day/symbol checks and measurement QA as runner_xs's prefix.
class Indexed:
    def __init__(self,f,columns):
        f.seek(-8,2)
        if f.read(8)[-4:]!=b"PAR1":raise q.Gate("INVALID_MAGIC")
        self.p=pq.ParquetFile(f,pre_buffer=False);self.cols=columns
        if not set(columns)<=set(self.p.schema_arrow.names):raise q.Gate("MISSING_COLUMNS")
        c=self.p.schema.names.index("wind_code");self.bounds=[]
        for i in range(self.p.metadata.num_row_groups):
            st=self.p.metadata.row_group(i).column(c).statistics
            if st is None or not st.has_min_max:raise q.Gate("UNINDEXED_ROW_GROUP")
            self.bounds.append((q.norm(st.min),q.norm(st.max)))
        self.last=None;self.tab=None
    def fetch(self,sym,day):
        prefix=sym[:6];upper=f"{int(prefix)+1:06d}";grouped=[]
        for i,(low,high) in enumerate(self.bounds):
            if high<prefix or low>=upper:continue
            if self.last!=i:
                self.tab=self.p.read_row_group(i,columns=self.cols,use_threads=False);self.last=i
            v=self.tab.filter(pc.starts_with(self.tab["wind_code"],prefix))
            if v.num_rows:
                if not pc.all(pc.equal(pc.utf8_upper(v["wind_code"]),sym)).as_py():raise q.Gate("SYMBOL_SUFFIX_MISMATCH")
                if not pc.all(pc.equal(v["date"],int(day))).as_py():raise q.Gate("DATE_MISMATCH")
                grouped.append(v)
        if not grouped:raise q.Gate("MISSING_SYMBOL")
        return pa.concat_tables(grouped)
def notional_check(sym,t):
    tt,tok=q.tm(t);price=q.arr(t,"price");vol=q.arr(t,"volume");tc=q.codes(t,"trade_code");bs=q.codes(t,"bs_flag")
    potential=tok&q.pos(price)&q.pos(vol)&(tc!="C")
    legal=(tc=="0") if sym.endswith("SZ") else np.isin(tc,["OTHER_OR_NULL","0"])
    good=potential&legal&q.session(tt);signed=good&np.isin(bs,["B","S"])
    gross=float(np.sum(price[good]*vol[good]/10000))
    n=price[signed]*vol[signed]/10000
    signed_gross=float(n.sum());coverage=q.ratio(signed_gross,gross)
    im=q.persist.imbalance(signed_gross,float(np.dot(n,np.where(bs[signed]=="B",1.,-1.))))
    return (coverage is not None and coverage>=.99 and im is not None),coverage
def main():
    anchor=sys.argv[1];shard=int(sys.argv[2]);assert shard in (0,1,2)
    selected=block(anchor)[12*shard:12*(shard+1)]
    day=selected[0]["date"].replace("-","");q.DAY=day
    assert re.fullmatch(r"\d{8}",day) and day<="20260924"
    stem=anchor+"_s"+str(shard)
    done=0;stop=None
    def emit(r):
        write(stem+"_"+r["code"]+".json",r)
        print("SYNCQA_STOCK",json.dumps({k:v for k,v in r.items() if k!="valid_mask"},ensure_ascii=False),flush=True)
    def fail_status(e):
        return str(e) if isinstance(e,q.Gate) else type(e).__name__
    def record_access(reason):
        if reason in ACCESS:write("ACCESS_STOP.json",{"reason":reason,"anchor":anchor,"shard":shard})
    try:
        sizes=q.fetch_sizes(day)
        if not all(n in sizes for n in q.specs):raise q.Gate("MISSING_STREAM")
        with ExitStack() as stack:
            rqs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
            rts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
            quotes=Indexed(rqs,q.specs["行情.parquet"]);trades=Indexed(rts,q.specs["逐笔成交.parquet"])
            for row in selected:
                r=dict(row);code=r["code"];ex,number=code.split(".");sym=number+"."+ex.upper()
                try:
                    qt=quotes.fetch(sym,day);tt=trades.fetch(sym,day)
                    flow,receipt=q.qa(sym,qt,tt);r.update(receipt)
                    if flow is not None:
                        passed,cov=notional_check(sym,tt);r["signed_notional_coverage"]=cov
                        if not passed:
                            r["status"]="QA_FAIL";r["failures"].append("SIGNED_NOTIONAL_COVERAGE_OR_IMBALANCE")
                        else:
                            mask=np.isfinite(flow).all(axis=1)
                            assert len(mask)==237 and int(mask.sum())==r["signed_minutes"]
                            r["valid_mask"]="".join("1" if v else "0" for v in mask)
                    del qt,tt,flow
                except Exception as e:
                    reason=fail_status(e);r.update(status="READ_FAILED",reason=reason)
                    if reason in STOP:stop=reason
                emit(r);done+=1
                if stop:
                    record_access(stop);break
    except Exception as e:
        stop=fail_status(e);record_access(stop)
    write(stem+"_receipt.json",{"anchor":anchor,"shard":shard,"planned":12,"completed":done,"stop_reason":stop,"budget":q.budget,"raw_persisted":False})
    print("SYNCQA_SHARD_DONE",json.dumps({"anchor":anchor,"shard":shard,"completed":done,"stop_reason":stop,"budget":q.budget}),flush=True)
if __name__=="__main__":main()
