"""Reusable immutable research source adapter. No public raw output or automatic source substitution."""
import hashlib,json,re
from pathlib import Path
from datetime import date
from huggingface_hub import hf_hub_download
REG=json.loads(Path(__file__).with_name("sources.json").read_text())
MIN=REG["minute_ohlcv"]; DAILY=REG["daily_reference"]
def sha(p):
 with open(p,"rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def verify_daily(p):
 if sha(p)!=DAILY["sha256"]:raise ValueError("Daily reference checksum mismatch")
def bounds(start,end_exclusive):
 s,e=date.fromisoformat(start),date.fromisoformat(end_exclusive)
 if not s<e<=date(2026,8,8) or e>date.fromisoformat(REG["freeze_last_allowed"]):raise ValueError("Invalid or sealed/source-unavailable interval")
 return s,e
def fetch(code,root):
 if not re.fullmatch(r"(sh|sz)\.[0-9]{6}",code):raise ValueError("Invalid code")
 ex,ticker=code.split(".");fn=MIN["path_template"].format(exchange=ex.upper(),ticker=ticker)
 p=Path(hf_hub_download(repo_id=MIN["repo"],repo_type="dataset",revision=MIN["revision"],filename=fn,local_dir=root,token=False))
 return p,dict(code=code,path=fn,bytes=p.stat().st_size,sha256=sha(p),rev=MIN["revision"])
def minute_query(p,start,end_exclusive):
 """Bound-parameter minute query; dates and source limits enforced before SQL.
 Caller performs code, label, totals and OHLC validation."""
 s,e=bounds(start,end_exclusive)
 return ("select symbol,exchange,timestamp,open,high,low,close,volume,turnover from read_parquet(?) where timestamp>=? and timestamp<?",[str(p),s,e])
def quality(d):
 """In-place independently referenced daily quality flags. Full-day flags are outcome-side QA,
 never real-time feature masks."""
 d["ref_eligible"]=d.ts.eq(1)&d.st.eq(0)&d.vol.gt(0)&d.amt.gt(0)
 d["volume_ok"]=d.v.eq(d.vol)
 d["amount_ok"]=(d.a/d.amt-1).abs().le(MIN["validation"]["daily_amount_relative_tolerance"])
 tol=MIN["validation"]["daily_ohlc_absolute_tolerance"]
 d["ohlc_ok"]=(d.o_first-d.op).abs().le(tol)&(d.c_last-d.cl).abs().le(tol)&(d.h-d.hi).abs().le(tol)&(d.l-d.lo).abs().le(tol)
 d["grid_ok"]=d.bars.eq(d.unique_m)&d.ncore.eq(MIN["validation"]["minute_core_labels"])&d.bad.eq(0)
 d["qa"]=d.volume_ok&d.amount_ok&d.ohlc_ok&d.grid_ok
 return d


def quality_price_research_2026(d):
 """Explicit conditional daily quality for Jan–Jul 2026 price research only.
 Original qa/volume_ok remain strict; callers must independently gate >=95%
 per calendar month before returns. For Apr–Jul, separate bounded lot-resolution
 equivalence, not a volume correction or proof of upstream vendor convention.
 Outside 2026-04-01..2026-07-31 the conditional flag equals strict QA.
 Never use full-day QA as a time-T feature or apply to fine-grained volume factors.
 """
 quality(d)
 d["vol_quantized_equiv"]=d.v.mod(100).eq(0)&d.vol.mod(1).eq(0)&d.v.sub(d.vol).abs().le(50)&d.v.gt(0)&d.vol.gt(0)
 d["equiv_allowed"]=d.date.between("2026-04-01","2026-07-31")
 d["qa_equiv"]=(d.volume_ok|(d.equiv_allowed&d.vol_quantized_equiv))&d.amount_ok&d.ohlc_ok&d.grid_ok
 return d
