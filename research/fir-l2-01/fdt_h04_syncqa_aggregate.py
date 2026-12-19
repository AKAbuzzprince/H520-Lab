import json
from collections import Counter
from pathlib import Path
from fdt_h04_syncqa_manifest import DATES,block,OUT,write
def evaluate(rows):
    assert len(rows)==36
    good=[r for r in rows if r["status"]=="QA_PASS"]
    def mask(r):
        x=r["valid_mask"];assert len(x)==237 and set(x)<={"0","1"};return x
    market=[r for r in good if r["role"]=="MARKET"]
    market_sectors=len({r["industry"] for r in market});qs=Counter(r["quartile"] for r in market)
    market_ok=len(market)>=12 and market_sectors>=8 and all(qs[str(i)]>=2 for i in range(1,5))
    groups=sorted({r["industry"] for r in rows if r["role"]=="PEER"})
    contiguous=[i for i in range(236) if i!=119]
    assert len(contiguous)==235
    group_stats=[]
    for g in groups:
        members=[r for r in good if r["role"]=="PEER" and r["industry"]==g]
        windows=0
        if market_ok and len(members)>=4:
            mm=[mask(r) for r in market];pm=[mask(r) for r in members]
            windows=sum(all(x[i]=="1" for x in mm) and all(x[i]=="1" and x[i+1]=="1" for x in pm) for i in contiguous)
        group_stats.append({"industry":g,"qualified_members":len(members),"common_adjacent_windows":windows,
                            "qualified":market_ok and len(members)>=4 and windows>=100})
    c=Counter(r["status"] for r in rows)
    full=c["NOT_ATTEMPTED_OR_INCOMPLETE"]==0
    # A fully accounted block can include actual per-stock failed reads, but never unattempted slots.
    passed=full and market_ok and sum(x["qualified"] for x in group_stats)>=3
    return {"stock_status_counts":dict(c),"qualified_stock_days":len(good),"market_qualified_days":len(market),
            "market_industry_groups":market_sectors,"market_quartile_counts":dict(qs),
            "market_support_pass":market_ok,"group_support":group_stats,
            "completed":full,"qualified":passed}
def main():
    results=[];all_stock_rows=[];bytes_=0;requests_=0;missing_receipts=0
    for a in DATES:
        try:planned=block(a)
        except Exception:
            results.append({"anchor":a,"completed":False,"qualified":False,"status":"PRIOR_PANEL_NOT_VERIFIED"});continue
        rows=[]
        for idx,r in enumerate(planned):
            p=OUT/(a+"_s"+str(idx//12)+"_"+r["code"]+".json")
            if p.exists():
                x=json.loads(p.read_text());assert all(x[k]==r[k] for k in r)
                rows.append(x)
            else:rows.append(dict(r,status="NOT_ATTEMPTED_OR_INCOMPLETE"))
        receipts=[]
        for i in range(3):
            p=OUT/(a+"_s"+str(i)+"_receipt.json")
            if p.exists():
                x=json.loads(p.read_text());receipts.append(x)
                bytes_+=x["budget"]["bytes"];requests_+=x["budget"]["requests"]
            else:missing_receipts+=1
        metrics=evaluate(rows);metrics.update(anchor=a,date=DATES[a],shard_receipts=len(receipts))
        results.append(metrics);all_stock_rows.extend(rows)
        print("SYNCQA_BLOCK",json.dumps(metrics,ensure_ascii=False),flush=True)
    nq=sum(r["qualified"] for r in results);nc=sum(r["completed"] for r in results)
    g={"status":"PASS_SYNCHRONOUS_MEASUREMENT_PILOT_ONLY" if nc==4 and nq>=3 else "SYNCHRONOUS_SUPPORT_NOT_QUALIFIED",
       "planned_stock_days":144,"planned_blocks":4,"completed_blocks":nc,"qualified_blocks":nq,
       "stock_status_counts":dict(Counter(x["status"] for x in all_stock_rows)),"completed_shard_receipt_bytes":bytes_,
       "completed_shard_receipt_requests":requests_,"missing_shard_receipts":missing_receipts,
       "prediction_tested":False,"alpha_validated":False,"raw_persisted":False}
    write("gate.json",g);write("blocks.json",results);write("all_slot_qa.json",all_stock_rows)
    print("FDT_H04_SYNCQA_GATE",json.dumps(g),flush=True)
if __name__=="__main__":main()
