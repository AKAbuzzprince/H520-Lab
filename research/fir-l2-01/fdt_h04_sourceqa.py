"""FDT-H04-SOURCEQA-01: public snapshot parsing gate, not a predictive test."""
import re, json, io, hashlib, unicodedata
from collections import Counter
from pathlib import Path
import requests, pdfplumber
from urllib.parse import urlparse

ROOT="https://capcofile.oss-cn-beijing.aliyuncs.com/"
SOURCES=[
    dict(id="2023H2", url=ROOT+"2024/file/GwFj/2023年下半年上市公司行业分类结果（按行业排序）.pdf",
         title="2023年下半年上市公司行业分类结果", publication_bound="2024-07-25",
         dated_notice="https://static.cninfo.com.cn/finalpage/2024-07-25/1220719609.PDF",
         anchors={"002741":"C39","002299":"A03"}),
    dict(id="2024H2", url=ROOT+"2025/file/2024年下半年上市公司行业分类结果（按行业排序）.pdf",
         title="2024年下半年上市公司行业分类结果",publication_bound="2025-04-29",
         dated_notice="https://static.cninfo.com.cn/finalpage/2025-04-29/1223360681.PDF",
         anchors={"002299":"C13"})]
MAX_BYTES=30*1024**2
CODE=re.compile(r"(?<!\d)\d{6}(?!\d)")
def norm(x):
    return re.sub(r"\s+","",unicodedata.normalize("NFKC",x or ""))
def cat(s):
    m=re.search(r"\(([A-Z])\)",s)
    return m.group(1) if m else (s if re.fullmatch("[A-Z]",s) else "")
def consume(rows,state,records,errors):
    # Grid order only. Forward-fill within a merged table; never invent a category.
    for row in rows:
        row=[norm(c) for c in row]
        if len(row)!=6:
            if any(CODE.fullmatch(c) for c in row): errors["wrong_table_width"]+=1
            continue
        if not CODE.fullmatch(row[4]):
            if any(CODE.fullmatch(c) for c in row): errors["unexpected_code_column"]+=1
            continue
        if row[0]:
            category=cat(row[0])
            if not category: errors["invalid_category"]+=1
            if category!=state[0]: state[:]=[category,"","",""]
            state[0]=category
        if row[1]: state[1]=row[1]
        if row[2]:
            if not re.fullmatch(r"\d{2}",row[2]): errors["invalid_large_code"]+=1
            state[2]=row[2]
            state[3]=""
        if row[3]: state[3]=row[3]
        if not state[0] or not re.fullmatch(r"\d{2}",state[2]) or not state[3] or not row[5]:
            errors["unmapped_or_ambiguous"]+=1
        records.append((row[4], state[0], state[1], state[2], state[3]))
def fetch(url):
    assert urlparse(url).netloc=="capcofile.oss-cn-beijing.aliyuncs.com"
    with requests.get(url,stream=True,allow_redirects=False,timeout=(15,45),
                      headers={"Accept":"application/pdf","Accept-Encoding":"identity"}) as r:
        if r.status_code!=200: raise ValueError("HTTP_"+str(r.status_code))
        if r.headers.get("Content-Length") and int(r.headers["Content-Length"])>MAX_BYTES:
            raise ValueError("BYTE_LIMIT")
        chunks=[];n=0
        for chunk in r.iter_content(128*1024):
            n+=len(chunk)
            if n>MAX_BYTES: raise ValueError("BYTE_LIMIT")
            chunks.append(chunk)
        raw=b"".join(chunks)
        if not raw.startswith(b"%PDF-"): raise ValueError("NOT_PDF")
        return raw
def audit(s):
    raw=fetch(s["url"])
    counts=Counter();records=[];errors=Counter();state=["","","",""];title=False;page_diag=[]
    with pdfplumber.open(io.BytesIO(raw)) as doc:
        for i,p in enumerate(doc.pages):
            txt=p.extract_text() or ""
            title=title or s["title"] in norm(txt)
            onpage=Counter(CODE.findall(txt)); counts.update(onpage)
            n0=len(records)
            for t in p.extract_tables():
                consume(t,state,records,errors)
            extracted=Counter(row[0] for row in records[n0:])
            if extracted!=onpage: errors["page_code_multiset_disagree"]+=1
            page_diag.append({"page":i+1,"text_codes":sum(onpage.values()),"table_codes":sum(extracted.values())})
    rc=Counter(x[0] for x in records)
    by_code={x[0]:x[1]+x[3] for x in records}
    if rc!=counts: errors["global_code_multiset_disagree"]+=1
    duplicates=sum(v-1 for v in rc.values() if v>1)
    anchors={k:by_code.get(k)==v for k,v in s["anchors"].items()}
    gates={"title":title,"unique_codes_ge_4000":len(rc)>=4000,"no_duplicate":duplicates==0,
           "text_table_exact":rc==counts and not errors["page_code_multiset_disagree"],
           "no_parse_errors":not any(errors.values()),"external_sentinels_match":all(anchors.values())}
    return dict(id=s["id"],publication_bound=s["publication_bound"],dated_notice=s["dated_notice"],
                url=s["url"], pdf_sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw),
                mapping_sha256=hashlib.sha256(json.dumps(sorted(records),ensure_ascii=False,separators=(",",":")).encode()).hexdigest(),
                page_count=len(page_diag),text_code_occurrences=sum(counts.values()),table_code_occurrences=len(records),
                unique_codes=len(rc),duplicate_occurrences=duplicates,
                mainboard_prefix_count=sum(k.startswith(("000","001","002","003","600","601","603","605")) for k in rc),
                distinct_large_groups=len(set(by_code.values())),sentinels=anchors,gates=gates,
                errors={k:v for k,v in errors.items() if v},qualified=all(gates.values()),
                page_diagnostics=page_diag)
def selftest():
    rows=[["农业(A)","无","01","农业","002772","x"],[None,None,None,None,"600108","y"],
          ["制造业(C)","CA","13","农副食品","002299","z"]]
    state=["","","",""];records=[];err=Counter()
    consume(rows,state,records,err)
    assert not err and [x[1]+x[3] for x in records]==["A01","A01","C13"]
    consume([["bad",None,None,None,"002741","a"]],state,records,err)
    assert err["invalid_category"] and err["unmapped_or_ambiguous"]
def main():
    selftest()
    out=Path("evidence");out.mkdir(exist_ok=True)
    results=[]
    for s in SOURCES:
        try: a=audit(s)
        except Exception as e:
            # Public URLs only, but limit error logs to type and bounded fixed validation reason.
            msg=str(e) if isinstance(e,ValueError) and re.fullmatch(r"HTTP_\d+|BYTE_LIMIT|NOT_PDF",str(e)) else type(e).__name__
            a={"id":s["id"],"status":"SOURCE_OR_PARSE_FAILURE","reason":msg,"qualified":False}
        results.append(a)
        (out/(s["id"]+".json")).write_text(json.dumps(a,ensure_ascii=False,indent=2),encoding="utf-8")
        print("SNAPSHOT_QA",json.dumps({k:v for k,v in a.items() if k!="page_diagnostics"},ensure_ascii=False),flush=True)
    n=sum(x["qualified"] for x in results)
    gate={"status":"CANDIDATE_PUBLIC_SNAPSHOT_SOURCE_ONLY" if n==2 else "SOURCEQA_INCOMPLETE",
          "planned_snapshots":2,"qualified_snapshots":n,"synchronized_panel_validated":False,
          "pit_membership_panel_validated":False,"alpha_validated":False,"market_rows_read":0,"raw_persisted":False}
    (out/"gate.json").write_text(json.dumps(gate,indent=2))
    print("FDT_H04_SOURCEQA_01_GATE",json.dumps(gate),flush=True)
if __name__=="__main__": main()
