import json
from pathlib import Path
p=Path("evidence");p.mkdir(exist_ok=True)
D=["2023-04-03","2024-08-01","2025-05-06","2026-04-01"]
def load(prefix):
    return [json.loads((p/(prefix+d+".json")).read_text()) for d in D if (p/(prefix+d+".json")).exists()]
j=load("join_");m=load("meta_");n=sum(x["qualified"] for x in j);k=sum(x["qualified"] for x in m)
g={"status":"PASS_PANEL_METADATA_ONLY" if n==k==4 else "PANEL_METADATA_INCOMPLETE","planned_blocks":4,
   "join_completed":len(j),"join_qualified":n,"metadata_completed":len(m),"metadata_qualified":k,
   "planned_stock_days":144,"selected_stock_days":sum(x.get("planned",0) for x in j if x["qualified"]),
   "l2_rows_read":0,"exact_symbol_presence_verified":False,"minute_synchrony_validated":False,
   "universal_pit_validated":False,"alpha_validated":False}
(p/"gate.json").write_text(json.dumps(g,indent=2));print("FDT_H04_PANELQA_GATE",json.dumps(g),flush=True)
