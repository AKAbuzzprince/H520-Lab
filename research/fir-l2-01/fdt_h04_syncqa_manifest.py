import csv,hashlib,json
from pathlib import Path
PRIOR=Path("prior");OUT=Path("evidence");OUT.mkdir(exist_ok=True)
HASHES={"2023-04-03":"d9408b9148172b1c5fe42af9901b15d267c4ec3f5294b274eebc09ab9bb8d29f",
"2024-08-01":"9430d36a22d7037403cceaa4dad7b36a73d35d20760703e9809cd97346e5c943",
"2025-05-06":"228aaa3b2c6344026e566a9f4b2080d76fb83423b0d7e61557cbc9fdd2644cb2",
"2026-04-01":"5f11f27edd8f36a7a2b91bc0252e8e75c96710cd2ec7b1699a9223ad0122a919"}
DATES={"2023-04-03":"2023-04-04","2024-08-01":"2024-08-02","2025-05-06":"2025-05-07","2026-04-01":"2026-04-02"}
def block(a):
    g=json.loads((PRIOR/"gate.json").read_text())
    assert g["status"]=="PASS_PANEL_METADATA_ONLY" and g["selected_stock_days"]==144
    p=PRIOR/("panel_"+a+".csv")
    assert hashlib.sha256(p.read_bytes()).hexdigest()==HASHES[a]
    rows=list(csv.DictReader(p.open()))
    assert len(rows)==len({r["code"] for r in rows})==36
    assert {r["anchor"] for r in rows}=={a} and {r["date"] for r in rows}=={DATES[a]}
    assert DATES[a]<="2026-09-24"
    assert sum(r["role"]=="PEER" for r in rows)==20 and sum(r["role"]=="MARKET" for r in rows)==16
    return sorted(rows,key=lambda x:(x["code"].split(".")[1],x["code"]))
def write(n,a):
    (OUT/n).write_text(json.dumps(a,ensure_ascii=False,indent=2,allow_nan=False),encoding="utf-8")
if __name__=="__main__":
    import shutil
    for a in DATES:
        block(a)
        shutil.copyfile(PRIOR/("panel_"+a+".csv"),OUT/("panel_"+a+".csv"))
    print("FIXED_H04_PANELS_VERIFIED",flush=True)
