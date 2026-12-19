import json,hashlib,csv,shutil
from pathlib import Path
PRIOR=Path("fresh");OUT=Path("evidence");OUT.mkdir(exist_ok=True)
HASHES={"2023-08-15":"cf431183f40f197c5bb5efad604ba8cb3c10b0f15b7ace00743a218c53d4b3d0",
"2024-08-15":"da63cfe207029e42cd4277bd351c175595fae4a5b0380c55d15c9984e7c82bcd",
"2025-08-15":"2e6be05d8026be1e58e3587e37f7c16bde32f6dd9b6018113f4756bc27350bd5",
"2026-08-17":"99dee4f97c3e0b2984cf3c1cbe18ad80ff2bac8cc1bd6ebcde7f8915af98f6c3"}
DATES={"2023-08-15":"2023-08-16","2024-08-15":"2024-08-16","2025-08-15":"2025-08-18","2026-08-17":"2026-08-18"}
def write(n,a):
    (OUT/n).write_text(json.dumps(a,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf-8")
def block(a):
    g=json.loads((PRIOR/"gate.json").read_text())
    assert g["status"]=="PASS_FRESH_PANEL_METADATA_ONLY" and g["new_distinct_selected"]==g["targeted_membership_confirmed"]==144
    p=PRIOR/("panel_"+a+".csv")
    assert hashlib.sha256(p.read_bytes()).hexdigest()==HASHES[a]
    rows=list(csv.DictReader(p.open()))
    assert len(rows)==len({r["code"] for r in rows})==36
    assert {r["anchor"] for r in rows}=={a} and {r["date"] for r in rows}=={DATES[a]}
    assert DATES[a]<="2026-09-24"
    markets=[r for r in rows if r["role"]=="MARKET"];peers=[r for r in rows if r["role"]=="PEER"]
    assert len(markets)==16 and len(peers)==20
    from collections import Counter
    assert sorted(Counter(r["industry"] for r in peers).values())==[5]*4
    assert Counter(r["quartile"] for r in markets)=={"1":4,"2":4,"3":4,"4":4}
    assert len({r["industry"] for r in markets})>=8
    return sorted(rows,key=lambda x:(x["code"].split(".")[1],x["code"]))
def verify():
    i=json.loads((PRIOR/"independence.json").read_text());assert i["new_distinct_selected"]==144 and i["old_overlap"]==0
    rows=[x for a in DATES for x in block(a)]
    assert len(rows)==len({r["code"] for r in rows})==144
    for a in DATES:shutil.copyfile(PRIOR/("panel_"+a+".csv"),OUT/("panel_"+a+".csv"))
    write("manifest_receipt.json",{"source_run":50480383659,"source_artifact":17306339926,"hashes":HASHES,"independence":i,"dates":DATES})
if __name__=="__main__":verify();print("PEER02_FIXED_MANIFESTS_VERIFIED",flush=True)
