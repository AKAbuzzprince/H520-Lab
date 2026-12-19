"""Data-only transaction-key forensics. No model fit, no eligibility changes."""
import json,re,math
from collections import Counter,defaultdict
from contextlib import ExitStack
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq
import fdt_h04_measure_core as q
from fdt_h04_syncqa_runner import Indexed,ACCESS,STOP
from fdt_h04_peer02_manifest import block,write,OUT,DATES
ANCHOR="2025-08-15"
PRIOR=Path("replication")
def counts(keys):
    c=Counter(keys)
    return {"rows":len(keys),"distinct_keys":len(c),"duplicate_groups":sum(v>1 for v in c.values()),
            "duplicate_excess_rows":sum(v-1 for v in c.values()),"largest_multiplicity":max(c.values(),default=0)}
def audit(t,sym,extra):
    raw=t.to_pydict();cols=t.column_names
    ids=q.ids(t,"trade_id");tm,tok=q.tm(t)
    price=q.arr(t,"price");vol=q.arr(t,"volume");tc=q.codes(t,"trade_code");bs=q.codes(t,"bs_flag")
    potential=tok&q.pos(price)&q.pos(vol)&(tc!="C")
    legal=(tc=="0") if sym.endswith("SZ") else np.isin(tc,["OTHER_OR_NULL","0"])
    execs=potential&legal;cont=execs&q.session(tm);signed=cont&np.isin(bs,["B","S"])
    scopes={"all":np.ones(len(ids),bool),"executions_all_day":execs,"continuous_executions":cont,"signed_continuous":signed,
            "other_rows":~execs}
    # Exact projected tuple; no assumption that uniqueness of a composite proves official key semantics.
    fields=[tuple(raw[k][i] for k in cols) for i in range(len(ids))]
    check={}
    for name,mask in scopes.items():
        ii=np.flatnonzero(mask).tolist()
        keys=[ids[i] for i in ii if ids[i] is not None]
        ck={"rows":len(ii),"missing_trade_id":sum(ids[i] is None for i in ii),"zero_trade_id":sum(ids[i]==0 for i in ii),
            "negative_trade_id":sum(ids[i] is not None and ids[i]<0 for i in ii),
            "non_null_id":counts(keys),"projected_row":counts([fields[i] for i in ii])}
        ck["candidate_composites"]={}
        for add in [["trade_code"],["time"],["ask_order_id","bid_order_id"]]+[[k] for k in extra]:
            vals=[(ids[i],)+tuple(raw[k][i] for k in add) for i in ii if ids[i] is not None and all(raw[k][i] is not None for k in add)]
            ck["candidate_composites"]["trade_id+"+"+".join(add)]={"complete_key_rows":len(vals),**counts(vals)}
        check[name]=ck
    by=defaultdict(list)
    for i,x in enumerate(ids):
        if x is not None:by[x].append(i)
    collisions=Counter();diff=Counter();same_projected_exec_excess=0;excess_notional=0.;excess_vol=0.
    for ixs in by.values():
        if len(ixs)<2:continue
        n=sum(bool(execs[i]) for i in ixs);m=sum(bool(signed[i]) for i in ixs)
        collisions["groups_with_no_execution" if n==0 else "groups_with_one_execution" if n==1 else "groups_with_multiple_executions"]+=1
        if m>=2:collisions["groups_with_multiple_signed_continuous_executions"]+=1
        for k in cols:
            if len({raw[k][i] for i in ixs})>1:diff[k]+=1
        seen=set()
        for i in ixs:
            if not execs[i]:continue
            if fields[i] in seen:
                same_projected_exec_excess+=1;excess_notional+=price[i]*vol[i];excess_vol+=vol[i]
            seen.add(fields[i])
    all_notional=float(np.sum(price[execs]*vol[execs]));all_vol=float(np.sum(vol[execs]))
    out={"scope":check,"id_collision_classes":dict(collisions),"collision_groups_differ_by_field":dict(diff),
         "identical_projected_execution_excess_rows":same_projected_exec_excess,
         "identical_projected_execution_excess_notional_share":float(excess_notional/all_notional) if all_notional>0 else None,
         "identical_projected_execution_excess_volume_share":float(excess_vol/all_vol) if all_vol>0 else None,
         "projected_columns":cols,"raw_persisted":False}
    return out
def selftest():
    c=counts([1,1,2,3,3,3]);assert c=={"rows":6,"distinct_keys":3,"duplicate_groups":2,"duplicate_excess_rows":3,"largest_multiplicity":3}
def run():
    selftest();q.DAY=DATES[ANCHOR].replace("-","");rows=block(ANCHOR)
    old=json.loads((PRIOR/"all_slot_qa.json").read_text())
    old={r["code"]:r for r in old if r["anchor"]==ANCHOR}
    assert len(old)==36 and sum("TRADE_ID_MISSING_OR_DUPLICATED" in x["failures"] for x in old.values())==24
    assert json.loads((PRIOR/"gate.json").read_text())["status"]=="SUPPORT_INSUFFICIENT"
    results=[];stopped=None
    try:sizes=q.fetch_sizes(q.DAY)
    except Exception as e:
        why=str(e) if isinstance(e,q.Gate) else type(e).__name__
        write("idqa_gate.json",{"status":"SOURCE_BLOCKED","reason":why,"read":0,"raw_persisted":False});return
    for shard in range(3):
        q.budget={"bytes":0,"requests":0}
        if stopped in ACCESS:break
        try:
            with ExitStack() as stack:
                qs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
                ts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
                qt=Indexed(qs,q.specs["行情.parquet"])
                # Inspect all column names; only add explicitly named possible key namespaces.
                ts.seek(0)
                pt=pq.ParquetFile(ts,pre_buffer=False)
                schema=pt.schema_arrow
                extras=[n for n in schema.names if n not in q.specs["逐笔成交.parquet"] and re.fullmatch(r"(channel(_?(no|id|num|number|code))?|appl_seq_num|applseqnum|biz_index|bizindex|seq_no|sequence_no|sequence|exec_id)",n,re.I)]
                write("idqa_schema.json",{"columns":[{"name":f.name,"type":str(f.type)} for f in schema],"possible_key_namespace_columns":extras,"schema_is_not_semantic_proof":True})
                tt=Indexed(ts,q.specs["逐笔成交.parquet"]+extras)
                for row in rows[shard*12:(shard+1)*12]:
                    r=dict(row);code=row["code"];ex,num=code.split(".");sym=num+"."+ex.upper()
                    try:
                        qu=qt.fetch(sym,q.DAY);tr=tt.fetch(sym,q.DAY)
                        _,qa=q.qa(sym,qu,tr)
                        prior=old[code]
                        r.update(status="DIAGNOSED",old_qa_status=prior["status"],old_failures=prior["failures"],unchanged_qa=qa,
                                 replay_matches=bool(qa["status"]==prior["status"] and qa["failures"]==prior["failures"] and qa["trade_rows"]==prior["trade_rows"] and qa["quote_rows"]==prior["quote_rows"]),
                                 diagnostics=audit(tr,sym,extras))
                        del qu,tr
                    except Exception as e:
                        why=str(e) if isinstance(e,q.Gate) else type(e).__name__
                        r.update(status="READ_FAILED",reason=why)
                        if why in STOP:stopped=why
                    results.append(r);write("idqa_"+code+".json",r)
                    print("IDQA_STOCK",json.dumps(r,ensure_ascii=False,allow_nan=False),flush=True)
                    if stopped in STOP:break
        except Exception as e:
            stopped=str(e) if isinstance(e,q.Gate) else type(e).__name__
        write("idqa_shard_"+str(shard)+".json",{"shard":shard,"budget":dict(q.budget),"stop_reason":stopped,"raw_persisted":False})
        if stopped in ACCESS:break
        stopped=None
    good=[r for r in results if r["status"]=="DIAGNOSED"]
    bad=[r for r in good if "TRADE_ID_MISSING_OR_DUPLICATED" in r["old_failures"]]
    def summary(rr):
        out={}
        for name in ["all","executions_all_day","continuous_executions","signed_continuous","other_rows"]:
            vals=[r["diagnostics"]["scope"][name] for r in rr]
            out[name]={"rows":sum(x["rows"] for x in vals),"stock_days_with_null_id":sum(x["missing_trade_id"]>0 for x in vals),
                       "stock_days_with_duplicate_nonnull_id":sum(x["non_null_id"]["duplicate_excess_rows"]>0 for x in vals),
                       "null_id_rows":sum(x["missing_trade_id"] for x in vals),
                       "duplicate_nonnull_excess_rows":sum(x["non_null_id"]["duplicate_excess_rows"] for x in vals),
                       "stock_days_with_projected_duplicate":sum(x["projected_row"]["duplicate_excess_rows"]>0 for x in vals)}
        return out
    gate={"status":"DIAGNOSTICS_COMPLETE_NO_REPAIR" if len(good)==36 and all(r["replay_matches"] for r in good) else "DIAGNOSTICS_INCOMPLETE_OR_SOURCE_DRIFT",
          "planned":36,"diagnosed":len(good),"prior_id_failures_diagnosed":len(bad),"replay_match":sum(r["replay_matches"] for r in good),
          "all":summary(good),"prior_id_failure_scope":summary(bad),
          "prior_id_failure_days_with_projected_execution_excess":sum(r["diagnostics"]["identical_projected_execution_excess_rows"]>0 for r in bad),
          "prior_id_failure_days_with_multiple_executions_per_id":sum(r["diagnostics"]["id_collision_classes"].get("groups_with_multiple_executions",0)>0 for r in bad),
          "qualification_changed":False,"model_evaluated":False,"raw_persisted":False}
    write("idqa_gate.json",gate);print("IDQA_GATE",json.dumps(gate,allow_nan=False),flush=True)
if __name__=="__main__":run()
