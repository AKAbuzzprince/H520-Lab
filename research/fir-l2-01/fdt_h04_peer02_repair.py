"""Restore only proven full logical-row duplicates, unchanged measurement and outcome gate."""
import json,shutil,hashlib
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
import numpy as np
import pyarrow as pa
import fdt_h04_measure_core as q
from fdt_h04_syncqa_runner import Indexed,notional_check,ACCESS,STOP
from fdt_h04_syncqa_aggregate import evaluate as support_evaluate
from fdt_h04_peer_core import moments,selftest
from fdt_h04_peer02_manifest import DATES,block,write,OUT
import fdt_h04_peer02_test_aggregate as original_gate
A="2025-08-15";OLD=Path("replication");AUDIT=Path("idqa")
def read(p):return json.loads(p.read_text())
def exact_unique(t):
    if len(set(t.column_names))!=len(t.column_names):raise q.Gate("AMBIGUOUS_SCHEMA")
    ids=q.ids(t,"trade_id")
    if any(x is None for x in ids):raise q.Gate("NULL_TRADE_ID")
    first={};keep=[]
    for i,x in enumerate(ids):
        if x not in first:
            first[x]=i;keep.append(i)
        else:
            # All fields from the physical schema, not only measurement columns.
            if not t.slice(first[x],1).equals(t.slice(i,1),check_metadata=False):
                raise q.Gate("CONFLICTING_FULL_ROW_FOR_TRADE_ID")
    if len(keep)==len(ids):return t,0
    return t.take(pa.array(keep,type=pa.int64())),len(ids)-len(keep)
def identity_selftest():
    t=pa.table({"trade_id":[1,1,2],"value":[10,10,10],"extra":[0,0,1]})
    v,n=exact_unique(t);assert n==1 and v.to_pydict()=={"trade_id":[1,2],"value":[10,10],"extra":[0,1]}
    for bad,reason in [(pa.table({"trade_id":[1,1],"value":[10,10],"extra":[0,1]}),"CONFLICTING_FULL_ROW_FOR_TRADE_ID"),
                       (pa.table({"trade_id":[1,None],"value":[10,10]}),"NULL_TRADE_ID")]:
        try:exact_unique(bad)
        except q.Gate as e:assert str(e)==reason
        else:raise AssertionError("FAILED_IDENTITY_SELFTEST")
def restore_old():
    g=read(OLD/"gate.json");d=read(AUDIT/"idqa_gate.json")
    assert g["status"]=="SUPPORT_INSUFFICIENT" and g["heldout_tests"]==0 and g["completed_moment_blocks"]==3 and g["qualified_industry_blocks"]==12
    assert d["status"]=="DIAGNOSTICS_COMPLETE_NO_REPAIR" and d["diagnosed"]==d["replay_match"]==36
    assert d["all"]["all"]["rows"]==1629555 and d["all"]["all"]["duplicate_nonnull_excess_rows"]==302
    assert d["all"]["executions_all_day"]["duplicate_nonnull_excess_rows"]==271
    kept={}
    for a in DATES:
        if a==A:continue
        paths=[OLD/("support_"+a+".json"),OLD/("moments_"+a+".json")]+[OLD/(a+"_"+r["code"]+".json") for r in block(a)]
        s=read(paths[0]);m=read(paths[1])
        assert s["all_four_group_support_pass"] and len(s["group_support"])==4 and all(x["qualified"] for x in s["group_support"])
        assert m["status"]=="MOMENTS_COMPLETE" and m["anchor"]==a and m["date"]==DATES[a]
        for p in paths:
            shutil.copyfile(p,OUT/p.name)
            assert (OUT/p.name).read_bytes()==p.read_bytes()
            kept[p.name]=hashlib.sha256(p.read_bytes()).hexdigest()
    write("unchanged_evidence_receipt.json",{"source_run":50491499164,"source_artifact":17310997816,"audit_run":50494750493,
                                          "audit_artifact":17313280329,"immutable_bytes":kept})
def same_pre(qa,prior):
    for k in ("status","failures","signed_minutes","quote_rows","trade_rows","recon_mode","full_day_recon_pass"):
        if qa[k]!=prior[k]:return False
    for k in ("direction_coverage","order_id_agreement","volume_ratio","amount_ratio","strict_prefix_volume_ratio","strict_prefix_amount_ratio"):
        if qa[k] is None or prior[k] is None:
            if qa[k]!=prior[k]:return False
        elif not np.isclose(qa[k],prior[k],rtol=0,atol=1e-12):return False
    return True
def masks(t,sym):
    tm,tok=q.tm(t);p=q.arr(t,"price");v=q.arr(t,"volume");tc=q.codes(t,"trade_code");bs=q.codes(t,"bs_flag")
    legal=(tc=="0") if sym.endswith("SZ") else np.isin(tc,["OTHER_OR_NULL","0"])
    x=tok&q.pos(p)&q.pos(v)&(tc!="C")&legal
    return int(x.sum()),int((x&q.session(tm)&np.isin(bs,["B","S"])).sum())
def main():
    selftest();identity_selftest();restore_old()
    selected=block(A);sectors=sorted({r["industry"] for a in DATES for r in block(a) if r["role"]=="PEER"})
    q.DAY=DATES[A].replace("-","");assert q.DAY=="20250818"
    flows={};rows=[];receipts=[];halt=None
    prior_slots={r["code"]:r for r in read(OLD/"all_slot_qa.json") if r["anchor"]==A}
    assert len(prior_slots)==36
    try:
        sizes=q.fetch_sizes(q.DAY)
        for shard in range(3):
            if halt in ACCESS:break
            q.budget={"bytes":0,"requests":0};stop=None;done=0
            try:
                with ExitStack() as stack:
                    qs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
                    ts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
                    qi=Indexed(qs,q.specs["行情.parquet"]);ti=Indexed(ts,q.specs["逐笔成交.parquet"])
                    full_schema=ti.p.schema_arrow;ti.cols=full_schema.names
                    write("full_source_schema.json",{"columns":[{"name":x.name,"type":str(x.type)} for x in full_schema],"all_read":True})
                    for row in selected[shard*12:(shard+1)*12]:
                        r=dict(row);code=r["code"];ex,num=code.split(".");sym=num+"."+ex.upper()
                        try:
                            prior=prior_slots[code];diag=read(AUDIT/("idqa_"+code+".json"))
                            assert diag["status"]=="DIAGNOSED" and diag["replay_matches"] and all(diag[k]==row[k] for k in row)
                            assert prior["status"] in ("QA_PASS","QA_FAIL") and prior["failures"] in ([],["TRADE_ID_MISSING_OR_DUPLICATED"])
                            expected=diag["diagnostics"]["scope"]["all"]["non_null_id"]["duplicate_excess_rows"]
                            exp_exec=diag["diagnostics"]["scope"]["executions_all_day"]["non_null_id"]["duplicate_excess_rows"]
                            exp_signed=diag["diagnostics"]["scope"]["signed_continuous"]["non_null_id"]["duplicate_excess_rows"]
                            assert bool(expected)==bool(prior["failures"]) and not diag["diagnostics"]["collision_groups_differ_by_field"]
                            qu=qi.fetch(sym,q.DAY);tr=ti.fetch(sym,q.DAY)
                            assert tr.schema.names==full_schema.names and tr.num_rows==diag["diagnostics"]["scope"]["all"]["rows"]
                            _,pre=q.qa(sym,qu,tr)
                            if not same_pre(pre,prior):raise q.Gate("PRIOR_QA_SOURCE_DRIFT")
                            cleaned,removed=exact_unique(tr)
                            if removed!=expected:raise q.Gate("PRIOR_DUPLICATE_COUNT_DRIFT")
                            b=np.array(masks(tr,sym));a=np.array(masks(cleaned,sym))
                            if (b-a).tolist()!=[exp_exec,exp_signed]:raise q.Gate("EXECUTION_REMOVAL_COUNT_DRIFT")
                            x,qa=q.qa(sym,qu,cleaned)
                            r.update(qa);r.update(full_row_identity_verified=True,pre_qa=pre,removed_exact_rows=removed,removed_execution_rows=exp_exec,
                                removed_signed_continuous_rows=exp_signed,all_source_columns_checked=len(full_schema.names),prior_replay=True,raw_persisted=False)
                            if x is not None:
                                passed,cov=notional_check(sym,cleaned);r["signed_notional_coverage"]=cov
                                if not passed:r["status"]="QA_FAIL";r["failures"].append("SIGNED_NOTIONAL_COVERAGE_OR_IMBALANCE")
                                else:
                                    mask=np.isfinite(x).all(axis=1)
                                    assert len(mask)==237 and int(mask.sum())==r["signed_minutes"]
                                    r["valid_mask"]="".join("1" if v else "0" for v in mask);flows[code]=x
                            if not removed and prior["status"]=="QA_PASS":
                                assert r["status"]=="QA_PASS" and r["valid_mask"]==prior["valid_mask"]
                            del qu,tr,cleaned,x
                        except Exception as e:
                            why=str(e) if isinstance(e,q.Gate) else type(e).__name__
                            r.update(status="REPAIR_BLOCKED",reason=why)
                            if why in STOP:stop=why
                        rows.append(r);done+=1;write(A+"_"+code+".json",r)
                        print("EXACT_REPAIR_STOCK",json.dumps({k:v for k,v in r.items() if k!="valid_mask"},allow_nan=False),flush=True)
                        if stop:break
            except Exception as e:stop=str(e) if isinstance(e,q.Gate) else type(e).__name__
            rec={"shard":shard,"completed":done,"stop_reason":stop,"budget":dict(q.budget)}
            receipts.append(rec);write("repair_shard_"+str(shard)+".json",rec)
            if stop in ACCESS:halt=stop
    except Exception as e:halt=str(e) if isinstance(e,q.Gate) else type(e).__name__
    success=[r for r in rows if r.get("full_row_identity_verified") and r.get("status") in ("QA_PASS","QA_FAIL")]
    removed=sum(r["removed_exact_rows"] for r in success);exe=sum(r["removed_execution_rows"] for r in success);signed=sum(r["removed_signed_continuous_rows"] for r in success)
    complete=len(success)==36 and len(rows)==36 and removed==302 and exe==signed==271
    repair={"status":"FULL_ROW_REPAIR_VERIFIED" if complete else "REPAIR_BLOCKED","date":DATES[A],"planned":36,"identity_verified":len(success),
            "removed_exact_rows":removed,"removed_execution_rows":exe,"removed_signed_continuous_rows":signed,"qa_counts":dict(Counter(r["status"] for r in rows)),
            "pre_source_rows":sum(r["pre_qa"]["trade_rows"] for r in success),"post_source_rows":sum(r["trade_rows"] for r in success),"raw_persisted":False,
            "no_model_change":True,"stop":halt}
    write("repair_gate.json",repair);print("EXACT_REPAIR_GATE",json.dumps(repair),flush=True)
    by={r["code"]:r for r in rows};account=[by.get(r["code"],dict(r,status="NOT_ATTEMPTED_OR_INCOMPLETE")) for r in selected]
    metrics=support_evaluate(account)
    strict=bool(complete and metrics["completed"] and metrics["market_support_pass"] and len(metrics["group_support"])==4 and all(g["qualified"] for g in metrics["group_support"]))
    metrics.update(qualified=strict,anchor=A,date=DATES[A],all_four_group_support_pass=strict,transport_receipts=receipts,raw_persisted=False)
    write("support_"+A+".json",metrics);print("EXACT_REPAIR_SUPPORT",json.dumps(metrics),flush=True)
    if strict:
        names,Q,n,parts=moments(selected,flows,{g["industry"]:g for g in metrics["group_support"]},sectors)
        assert n==sum(g["qualified_members"]*g["common_adjacent_windows"] for g in metrics["group_support"]) and len(parts)==4
        write("moments_"+A+".json",{"status":"MOMENTS_COMPLETE","anchor":A,"date":DATES[A],"stock_days_measured":len(flows),"rows":n,
                                     "features":names,"moments":Q.tolist(),"parts":parts,"raw_persisted":False})
    original_gate.main()
if __name__=="__main__":main()
