import json
from pathlib import Path
p=Path("evidence");p.mkdir(exist_ok=True)
D=json.loads((p/"anchors.json").read_text()) if (p/"anchors.json").exists() else []
def load(s):
    return [json.loads((p/(s+d+".json")).read_text()) for d in D if (p/(s+d+".json")).exists()]
j=load("join_");m=load("meta_");n=sum(x["qualified"] for x in j);k=sum(x["qualified"] for x in m)
i=json.loads((p/"independence.json").read_text()) if (p/"independence.json").exists() else {}
g={"status":"PASS_FRESH_PANEL_METADATA_ONLY" if len(D)==n==k==4 and i.get("new_distinct_selected")==144 else "FRESH_PANEL_METADATA_INCOMPLETE",
   "planned_blocks":4,"join_qualified":n,"metadata_qualified":k,"planned_stock_days":144,
   "new_distinct_selected":i.get("new_distinct_selected",0),"targeted_membership_confirmed":sum(x.get("targeted_membership_confirmed",0) for x in j),
   "l2_rows_read":0,"minute_synchrony_validated":False,"prediction_tested":False,"alpha_validated":False}
(p/"gate.json").write_text(json.dumps(g,indent=2));print("FDT_H04_PEER02_PANEL_GATE",json.dumps(g),flush=True)
