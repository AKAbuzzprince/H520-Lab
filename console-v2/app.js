"use strict";
const $=id=>document.getElementById(id),val=id=>$(id).value,num=id=>$(id).value===""?NaN:Number($(id).value),put=(id,s)=>$(id).textContent=s,show=(id,v)=>$(id).hidden=!v;
const CACHEKEY="H520_S25_VERIFIED_SCAN_V1";
let arm="S25";const armName=a=>({S25:"S25",ADV:"R25-ADV",ADV_GAP:"R25-ADV-GAP"}[a]||a);
const ledgerKey=a=>"H520_CONSENSUS_"+a+"_LEDGER_V1",orderKey=a=>"H520_CONSENSUS_"+a+"_INTENT_V1";
let ledger,intent=null,codes=[],report=null,plan=null,revision=0,job=null,authorized=false,busy=false,ocrBusy=false,storageOK=true,factorBusy=false;
function readArm(a){
 const l=S25.load(localStorage.getItem(ledgerKey(a))),i=JSON.parse(localStorage.getItem(orderKey(a))||"null");
 if(i&&(!S25.valid(i.code)||!["BUY","SELL"].includes(i.side)||!Number.isFinite(i.created)||i.side==="BUY"&&S25.intentWeight(i,a)===null||i.side==="SELL"&&(i.arm&&i.arm!==a||a!=="S25"&&!i.arm)))throw Error("委托记录损坏");
 return {ledger:l,intent:i,ok:true};
}
function loadArm(a){try{const x=readArm(a);ledger=x.ledger;intent=x.intent;storageOK=true}catch(e){storageOK=false;ledger=S25.newLedger();intent=null;put("holdingMsg","本地账本无法安全读取，暂停委托。")}}
loadArm(arm);
const short=s=>String(s||"").replace(/^(sh|sz)\./,""),dateTime=()=>{let x=new Intl.DateTimeFormat("sv-SE",{timeZone:"Asia/Shanghai",year:"numeric",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit",hourCycle:"h23"}).format(new Date());return x.replace(" ","T")},today=()=>dateTime().slice(0,10),iso=s=>/^\d{4}-\d{2}-\d{2}$/.test(s),same=(a,b)=>JSON.stringify([...a].sort())===JSON.stringify([...b].sort());
function persist(){try{localStorage.setItem(ledgerKey(arm),JSON.stringify(ledger));localStorage.setItem(orderKey(arm),JSON.stringify(intent));return true}catch(e){storageOK=false;put("holdingMsg","保存失败，已暂停新委托。请导出备份。");return false}}
function evt(kind,extra={}){ledger.events.push({kind,observedAt:new Date().toISOString(),...extra})}
function controls(){$("strategy").disabled=busy||factorBusy||ocrBusy;$("scan").disabled=!authorized||busy||factorBusy||ocrBusy||!iso(val("date"))||!$("complete").checked||codes.length>80;$("lock").disabled=!storageOK||factorBusy||ledger.paused||!!intent||!plan||!plan.qty;$("confirmBuy").disabled=!storageOK||factorBusy||busy||ocrBusy||!intent||intent.side!=="BUY";$("cancelBuy").disabled=factorBusy;$("confirmSell").disabled=!storageOK||factorBusy;renderArmSummary()}
function weightFor(a,p){if(a==="S25")return .25;try{const m=globalThis.H520Research?.metricsForReport(p);return m?(a==="ADV"?m.adv:m.combo):null}catch(e){return null}}
function renderArmSummary(){
 if(!$("summaryS25"))return;
 const p=report,c=short(p?.consensus_code),row=p?.stocks?.find(x=>short(x.code)===c),upper=num("upper");
 for(const a of S25.arms){let v;try{v=a===arm?{ledger,intent,ok:storageOK}:readArm(a)}catch(e){v={ok:false}}
 const w=weightFor(a,p),id="summary"+a;put(id+"Weight",w===null?"—":(w*100).toFixed(2)+"%");
 if(!v.ok){put(id,"账本异常");put(id+"Qty","—");continue}
 const l=v.ledger,o=v.intent;put(id,l.position?l.position.code+" · "+l.position.qty+"股":o?o.code+" · "+(o.pendingFill?"待核验":"待成交"):l.paused?"暂停":"空仓");
 const q=row&&w!==null&&iso(p.next_session)&&dateTime()<p.next_session+"T09:25:00"&&!o&&!l.position&&!l.paused?S25.planArm(l.cash,row.raw_close,upper,a,w):null;
 put(id+"Qty",o?.side==="BUY"?o.qty+"股":q?q.qty?q.qty+"股":"不足一手":"—");
 }
}
function researchHook(p){try{globalThis.H520Research?.render(p)}catch(e){console.error("Research display unavailable");put("researchMsg","研究模块不可用；S25保持独立")}}
function clearResults(){revision++;report=null;plan=null;researchHook(null);for(const id of ["f","s","target","when","cap","qty"])put(id,"—");put("signal","待计算");$("signal").className="tag";show("planControls",false);put("planMsg","候选或日期已变更，请重新计算");put("scope","手动候选观察 · 非全市场认证信号");$("complete").checked=false;renderHolding();controls()}
function renderCodes(){let box=$("chips");box.replaceChildren();codes.forEach(c=>{let b=document.createElement("button");b.className="chip";b.type="button";b.append(document.createTextNode(c+" "));let x=document.createElement("span");x.textContent="×";b.append(x);b.setAttribute("aria-label","移除 "+c);b.onclick=()=>{codes=codes.filter(y=>y!==c);renderCodes();clearResults()};box.append(b)});put("count",codes.length+" 只")}
function addText(s){let a=S25.codes(s);if(!a.length){put("ocrMsg","未识别到有效六位沪深主板代码；请检查截图或粘贴代码。");return}codes=[...new Set([...codes,...a])];renderCodes();clearResults();put("ocrMsg","识别 "+a.length+" 个代码，请逐一核对并确认名单完整。")}
async function api(body,params){let response=await fetch("/api/h520"+(params?"?"+new URLSearchParams(params):""),{method:body?"POST":"GET",headers:body?{"Content-Type":"application/json"}:{},body:body?JSON.stringify(body):undefined,cache:"no-store",signal:AbortSignal.timeout(40000)});let j=await response.json();if(!response.ok)throw Error(j.error||"接口不可用");return j}
async function session(){try{let j=await api();authorized=!!j.authorized;show("auth",!authorized);put("authMsg",j.ready?"":"后台未配置：请保留原版使用");$("login").disabled=!j.ready;controls()}catch(e){show("auth",true);put("authMsg","后台不可用，当前不生成信号")}}
$("login").onclick=async()=>{try{await api({action:"login",code:val("access")});$("access").value="";await session()}catch(e){put("authMsg",e.message)}};
$("date").onchange=()=>{clearResults();put("status","待计算")};$("complete").onchange=controls;
$("paste").onclick=async()=>{show("pasteBox",true);$("text").focus();try{let s=await navigator.clipboard.readText();if(s){$("text").value=s;addText(s)}}catch(e){}};
$("parse").onclick=()=>{addText(val("text"));$("text").value="";show("pasteBox",false)};
$("clear").onclick=()=>{codes=[];$("text").value="";renderCodes();clearResults();put("status","已清空")};
// Separate left-column pass avoids exchange badges (e.g. 融) adjacent to six digits.
// Full screenshot is still recognized; never replace the original pass with a fixed crop.
async function codeStrip(file){let url=URL.createObjectURL(file);try{let im=new Image();im.src=url;await im.decode();let w=im.naturalWidth,h=im.naturalHeight;if(w<100||h<100)throw Error("截图尺寸过小");let x=Math.round(w*.02),y=Math.round(h*.20),sw=Math.max(1,Math.round(w*.15)-x),sh=Math.max(1,Math.round(h*.90)-y);let src=document.createElement("canvas");src.width=sw;src.height=sh;let g=src.getContext("2d",{willReadFrequently:true});g.drawImage(im,x,y,sw,sh,0,0,sw,sh);let d=g.getImageData(0,0,sw,sh);S25.enhanceStrip(d.data);g.putImageData(d,0,0);let c=document.createElement("canvas"),scale=Math.max(2,Math.min(4,320/sw));c.width=Math.round(sw*scale);c.height=Math.round(sh*scale);let ctx=c.getContext("2d");ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality="high";ctx.drawImage(src,0,0,c.width,c.height);return c}finally{URL.revokeObjectURL(url)}}
let ocrLoader=null;
function loadOCR(){if(window.Tesseract)return Promise.resolve();if(!ocrLoader)ocrLoader=new Promise((resolve,reject)=>{let s=document.createElement("script");s.src="/ocr/tesseract.min.js";s.onload=resolve;s.onerror=()=>{ocrLoader=null;reject(Error("识别组件加载失败"))};document.head.appendChild(s)});return ocrLoader}
$("image").onchange=async()=>{let files=[...$("image").files];$("image").value="";if(!files.length)return;ocrBusy=true;controls();let worker=null;try{if(files.length>10||files.some(f=>!f.type.startsWith("image/")||f.size>15*1024*1024))throw Error("每次最多10张、单张不超过15MB");put("ocrMsg","正在加载本地识别模型…");await loadOCR();worker=await Tesseract.createWorker("eng",1,{workerPath:location.origin+"/ocr/worker.min.js",corePath:location.origin+"/ocr/core",langPath:location.origin+"/ocr/lang",workerBlobURL:false,logger:m=>{if(m.status==="recognizing text")put("ocrMsg","识别中 "+Math.round(m.progress*100)+"%")}});await worker.setParameters({tessedit_char_whitelist:"0123456789",tessedit_pageseg_mode:"11"});let whole=[],strips=[];for(let f of files){let first=await worker.recognize(f);whole.push(...S25.codes(first.data.text));let c=await codeStrip(f);let second=await worker.recognize(c);strips.push(...S25.codes(second.data.text))}let all=[...new Set([...strips,...whole])],extra=all.filter(c=>!whole.includes(c));if(!all.length){put("ocrMsg","未识别到股票代码，请核对原图或粘贴补充。");return}addText(all.join("\n"));put("ocrMsg","双重识别 "+all.length+" 个代码"+(extra.length?"，左列补识别 "+extra.length+" 个："+extra.join("、"):"")+"；请与原截图逐一核对。")}catch(e){put("ocrMsg","识别失败："+e.message+"；可改用批量粘贴。")}finally{if(worker)await worker.terminate().catch(()=>{});ocrBusy=false;controls()}};
$("scan").onclick=async()=>{if(busy||factorBusy)return;let date=val("date");if(!authorized||!$("complete").checked||!iso(date)||codes.length>80)return;let input=[...codes],holding=ledger.position?.code||"",rev=++revision,id=crypto.randomUUID();report=null;plan=null;researchHook(null);for(const x of ["f","s","target","when","cap","qty"])put(x,"—");put("signal","计算中");show("planControls",false);put("planMsg","正在等待行情验证");renderHolding();busy=true;controls();job={id,rev,date,input,holding};try{put("status","已提交行情计算…");await api({action:"scan",date,codes:input,holding,id});await poll(job)}catch(e){if(rev===revision){if(!showVerifiedCache(date,input,holding)){put("status",e.message+"；未产生新信号");put("signal","未验证")}}}finally{busy=false;job=null;controls()}};
async function poll(j){let start=Date.now(),errs=0;while(Date.now()-start<12*60000){if(j.rev!==revision)return;let x;try{x=await api(null,{action:"status",id:j.id});errs=0}catch(e){if(++errs>=4)throw e;put("status","暂时无法取结果，重试中");await new Promise(r=>setTimeout(r,5000));continue}if(j.rev!==revision)return;if(x.status==="failed")throw Error(x.error||"行情校验失败");if(x.status==="completed"){let p=x.report;if(!p||p.date!==j.date||p.request_id!==j.id||!p.evaluated||!p.ranking_available||!Array.isArray(p.input_codes)||!same(p.input_codes,j.input)||String(p.holding_code||"")!==j.holding)throw Error("结果与本次输入不一致");if(!S25.verifiedCache(p,j.date,j.input,j.holding))throw Error("行情完整性或数据源校验失败");report=p;try{localStorage.setItem(CACHEKEY,JSON.stringify(p))}catch(e){}renderReport();return}put("status",x.status==="packaging"?"正在校验报告…":"行情与排序计算中…");await new Promise(r=>setTimeout(r,5000))}throw Error("请求超时，请稍后重新计算")}
function showVerifiedCache(date,input,holding){let p=null;try{p=S25.verifiedCache(JSON.parse(localStorage.getItem(CACHEKEY)||"null"),date,input,holding)}catch(e){}if(!p)return false;report=null;plan=null;show("planControls",false);put("f",short(p.ranked_shadow_candidates?.[0])||"无");put("s",short(p.shallow_ranked_shadow_candidates?.[0])||"无");put("signal","缓存 · "+(short(p.consensus_code)||"不共振"));$("signal").className="tag";put("scope","同日同名单已核验缓存 · 只读");put("status","行情暂不可用，已显示此前核验结果；不生成新委托");put("planMsg","缓存只供参考，恢复在线校验后才生成执行计划");controls();return true}
function renderReport(){let p=report;researchHook(p);let f=short(p.ranked_shadow_candidates?.[0]),s=short(p.shallow_ranked_shadow_candidates?.[0]),c=short(p.consensus_code);put("f",f||"无");put("s",s||"无");put("signal",c?"共振 · "+c:"不共振");$("signal").className="tag"+(c?" ok":"");put("scope","手动候选 "+p.input_codes.length+" 只 · "+p.date+" · 非正式前瞻");put("status","计算完成 · "+p.date+" · "+({PRIMARY:"主端口",RETRY:"主端口恢复",BACKUP:"备用端口"}[p.provider_mode]||"来源待核验"));$("upper").value="";renderHolding();renderPlan()}
function renderPlan(){
 plan=null;const p=report,c=short(p?.consensus_code),row=p?.stocks?.find(x=>short(x.code)===c),w=weightFor(arm,p);
 for(const x of ["target","when","cap","qty"])put(x,"—");put("targetWeight",w===null?"—":(100*w).toFixed(2)+"%");show("planControls",false);
 try{
 if(!p)return put("planMsg","待完成扫描");
 if(!c)return put("planMsg","无共识，不建仓");
 put("target",c);put("when",p.next_session?p.next_session+" 开盘竞价":"下一交易日待核验");
 if(!row||!(row.raw_close>0))return put("planMsg","行情未核验");
 if(!iso(p.next_session)||dateTime()>=p.next_session+"T09:25:00")return put("planMsg","未核验下个交易日或已错过竞价");
 // Common legal price remains available for the three-arm comparison even if this account is occupied.
 show("planControls",true);
 if(ledger.position||intent||ledger.paused||!storageOK)return put("planMsg",ledger.paused?"风险暂停":ledger.position?"已有持仓，不新增":intent?"存在未结委托":"账本异常");
 if(w===null)return put("planMsg","先记录本日观察以计算ADV仓位");
 const v=S25.planArm(ledger.cash,row.raw_close,num("upper"),arm,w);
 if(v){plan={...v,arm,weight:w,code:c,date:p.next_session,signalDate:p.date};put("cap",v.limit.toFixed(2));put("qty",v.qty+" 股");put("planMsg",v.qty?"核对计划后锁定":"不足一手，不建仓")}
 else{put("cap",(Math.floor(row.raw_close*110+.50000001)/100).toFixed(2)+"（策略上限）");put("planMsg","填写次日合法涨停价")}
 }finally{controls()}
}
$("strategy").onchange=()=>{
 const next=val("strategy");if(!S25.arms.includes(next)||busy||factorBusy||ocrBusy){$("strategy").value=arm;return}
 arm=next;loadArm(arm);put("activeArm",armName(arm));put("holdingArm",armName(arm));
 $("buyPrice").value="";$("buyQty").value="";$("buyProof").checked=false;$("sellPrice").value="";$("sellProof").checked=false;
 put("holdingMsg","独立模拟账本 · "+armName(arm));
 // Shared candidate data may be reused; missing holding quote requires another scan.
 if(report&&ledger.position&&!holdingRow(report,ledger.position.code)){clearResults();put("status","切换账户后请扫描持仓行情")}
 else{renderHolding();renderPlan()}
};
function holdingRow(p,code){if(!p||!code)return null;return short(p.holding_data?.code)===code?p.holding_data:p.stocks?.find(x=>short(x.code)===code)||null}
$("upper").oninput=renderPlan;
$("lock").onclick=()=>{renderPlan();if(!plan||!plan.qty||!storageOK||factorBusy||ledger.position||intent||ledger.paused||dateTime()>=plan.date+"T09:25:00")return;intent={side:"BUY",arm,weight:plan.weight,code:plan.code,date:plan.date,signalDate:plan.signalDate,limit:plan.limit,qty:plan.qty,created:Date.now()};evt("BUY_INTENT",{...intent});$("buyQty").value=intent.qty;$("buyPrice").value="";$("buyProof").checked=false;persist();renderHolding();renderPlan()};
function renderHolding(){let p=ledger.position,h=holdingRow(report,p?.code),dates=[...new Set([...(report?.session_dates||[]),...(report?.future_sessions||[])])].sort();put("holding",p?p.code+" · "+p.qty+" 股":"空仓");put("risk",ledger.paused?"回撤暂停":"正常");$("risk").className=ledger.paused?"warn":"";for(const x of ["ret","days","stop","expiry","exit"])put(x,x==="days"?"— / 5":"—");show("buy",!!intent&&intent.side==="BUY");show("sell",!!p);show("sellRecord",!!intent&&intent.side==="SELL");if(intent?.side==="BUY"){
 put("intentText",intent.code+" · "+intent.date+" · ≤ "+intent.limit.toFixed(2)+" · "+intent.qty+" 股");
 const pending=intent.pendingFill;
 if(pending){$("buyPrice").value=pending.price;$("buyQty").value=pending.qty;$("buyProof").checked=true}
 else if(!$("buyQty").value)$("buyQty").value=intent.qty;
 $("buyPrice").disabled=!!pending||factorBusy;$("buyQty").disabled=!!pending||factorBusy;$("buyProof").disabled=!!pending||factorBusy;
 $("confirmBuy").textContent=pending?"核验并入账":"记录成交";
 $("cancelBuy").textContent=pending?"撤销待核验记录":"取消／未成交";
 put("factorStatus",pending?"成交记录已保存 · 待自动核验": "复权因子自动核验");
}if(!p){controls();return}put("stop",(p.entryAdj*.96).toFixed(4)+"（同复权口径）");let st=null;
if(report&&h&&short(h.code)===p.code){if(!Number.isFinite(h.adjust_factor)||Math.abs(h.adjust_factor/p.factor-1)>1e-9){put("holdingMsg","复权因子发生变化，需人工核对公司行为；暂停自动更新。");ledger.paused=true;p.corpActionBlocked=true;persist()}else{st=S25.exitStatus(p,report.session_dates||[],report.date,h);if(Number.isFinite(st.ret)&&Number.isFinite(st.n)){let newer=!p.lastDate||report.date>=p.lastDate;if(newer){S25.mark(ledger,h.adjusted_close);if(st.reason&&!p.pending)p.pending=st.reason;p.lastDate=report.date;p.lastN=st.n;p.lastMark=h.adjusted_close;persist()}put("ret",(st.ret*100).toFixed(2)+"%");put("days",st.n+" / 5");put("exit",p.pending||st.label)}else put("exit",st.label)}}else if(p.pending)put("exit",p.pending+" · 待处理");else put("exit","扫描持仓行情后更新");let e=dates.indexOf(p.date),expiry=e>=0?dates[e+4]:p.expiry;if(iso(expiry)){p.expiry=expiry;put("expiry",expiry);persist()}put("risk",ledger.paused?"回撤暂停":"正常");$("risk").className=ledger.paused?"warn":"";if(intent?.side==="SELL")put("sellIntent",intent.code+" · "+intent.date+" · "+intent.auction+" · "+intent.reason);else put("sellIntent","止损次开；第五交易日预先锁定收盘竞价。");$("lockSell").disabled=!!intent||!storageOK||(!p.pending&&!iso(p.expiry));controls()}
async function fetchEntryReport(i){
 const id=crypto.randomUUID();
 await api({action:"scan",date:i.date,codes:[],holding:i.code,id});
 const began=Date.now();let errs=0;
 while(Date.now()-began<12*60000){
  let x;try{x=await api(null,{action:"status",id});errs=0}catch(e){if(++errs>=4)throw e;await new Promise(r=>setTimeout(r,5000));continue}
  if(x.status==="failed")throw Error("行情核验未通过；成交记录已保留，可重试");
  if(x.status==="completed"){
   const p=x.report;if(!p||p.request_id!==id||!S25.verifiedCache(p,i.date,[],i.code))throw Error("成交日行情不匹配");
   return p;
  }
  await new Promise(r=>setTimeout(r,5000));
 }
 throw Error("行情核验超时；成交记录已保留，可重试");
}
$("confirmBuy").onclick=async()=>{
 let i=intent;
 if(!i||i.side!=="BUY"||!storageOK||ledger.position||factorBusy||busy)return;
 if(!i.pendingFill){
  const price=num("buyPrice"),qty=num("buyQty");
  const err=S25.fillError(i,ledger.cash,price,qty,$("buyProof").checked,dateTime(),arm);
  if(err){put("planMsg",err);return put("factorStatus",err)}
  i.pendingFill={price,qty,proof:true,capturedAt:new Date().toISOString(),capturedLocal:dateTime()};
  evt("BUY_FILL_PENDING",{code:i.code,date:i.date,...i.pendingFill});
  if(!persist())return;
  renderHolding();
 }
 // The provider publishes completed daily data after the existing 16:00 cutoff.
 if(today()===i.date&&dateTime()<i.date+"T16:00:00"){put("factorStatus","成交已保存，16:00后点击核验并入账");return}
 if(!authorized){put("factorStatus","成交已保存，请登录后核验");return}
 if(today()<i.date||(Date.parse(today())-Date.parse(i.date)>7*86400000)){put("factorStatus","超出行情核验日期范围，保留记录，请人工核对");return}
 const v=i.pendingFill,err=S25.fillError(i,ledger.cash,v.price,v.qty,v.proof,v.capturedLocal,arm);
 if(err)return put("factorStatus",err);
 factorBusy=true;let failure=null;controls();put("factorStatus","正在核验成交日行情…");
 try{
  let p=report,ev=S25.entryFactor(p,i.code,i.date);
  if(!ev){p=await fetchEntryReport(i);ev=S25.entryFactor(p,i.code,i.date)}
  if(!ev)throw Error("复权数据未通过校验，成交记录已保留");
  if(intent!==i||ledger.position||!storageOK)throw Error("账本状态变化，请重新核对");
  const cost=v.price*v.qty,fee=S25.fee(cost);
  const w=S25.intentWeight(i,arm);if(w===null||cost+fee>ledger.cash*w+1e-8)throw Error("成交超出已锁定预算");
  ledger.cash-=cost+fee;ledger.position={code:i.code,date:i.date,qty:v.qty,price:v.price,factor:ev.factor,entryAdj:v.price*ev.factor,cost,pending:null};ledger.nav=ledger.cash+cost;ledger.peak=Math.max(ledger.peak,ledger.nav);
  evt("BUY_SIMULATED",{code:i.code,date:i.date,qty:v.qty,price:v.price,factor:ev.factor,intent:i,factorEvidence:{date:ev.date,provider:ev.provider,request_id:ev.request_id,raw_sha256:ev.raw_sha256,factor_sha256:ev.factor_sha256}});
  // A delayed reconciliation must not silently skip prior holding-day decisions.
  if(today()>i.date){ledger.paused=true;evt("LATE_ENTRY_RECONCILIATION",{date:i.date,reconciled:today()})}
  intent=null;$("buyProof").checked=false;$("buyPrice").value="";$("buyQty").value="";
  if(!persist())throw Error("账本保存失败，请导出备份");
  report={...p,holding_data:ev.row};renderHolding();clearResults();
  put("status","成交已入账 · 复权因子自动核验");
  put("holdingMsg",ledger.paused?"风险暂停：如跨日补核验，需核对期间退出条件。":"成交已核验，持仓管理已更新。");
 }catch(e){failure=e.message;put("planMsg",e.message)}
 finally{factorBusy=false;renderHolding();controls();if(failure)put("factorStatus",failure)}
};
$("cancelBuy").onclick=()=>{if(intent?.side!=="BUY"||factorBusy)return;if(intent.pendingFill){if(!confirm("撤销已保存的待核验成交记录？原委托仍保留。"))return;evt("BUY_FILL_PENDING_REVOKED",{intent:{...intent}});delete intent.pendingFill;persist();$("buyProof").checked=false;renderHolding();return}if(!confirm("确认记录为未成交或撤销？"))return;evt("BUY_CANCELLED",{intent});intent=null;$("buyPrice").value="";$("buyQty").value="";$("buyProof").checked=false;persist();clearResults()};
$("lockSell").onclick=()=>{let p=ledger.position;if(!p||intent||!storageOK)return;let reason=p.pending||"TIME5",date,auction;if(reason==="TIME5"&&!p.pending){if(p.lastN!==4)return put("sellIntent","第四个持仓日收盘后再锁定第五日退出");date=p.expiry;auction="收盘竞价"}else{date=report?.next_session;auction="开盘竞价";if(!iso(date)||report?.date!==p.lastDate)return put("sellIntent","待最新持仓行情和交易日历核验")}let cutoff=auction==="收盘竞价"?"T14:57:00":"T09:25:00";if(!iso(date)||dateTime()>=date+cutoff)return put("sellIntent","未核验或已错过竞价，按后续交易日顺延");intent={side:"SELL",arm,code:p.code,date,auction,reason,qty:p.qty,created:Date.now()};evt("SELL_INTENT",{...intent});persist();renderHolding()};
$("confirmSell").onclick=()=>{let i=intent,p=ledger.position,price=num("sellPrice");if(!i||i.side!=="SELL"||!p||p.corpActionBlocked||!storageOK||!$("sellProof").checked||i.date!==today()||dateTime()<i.date+(i.auction==="收盘竞价"?"T15:00:00":"T09:25:00")||!(price>0))return put("sellIntent","退出日期、价格或成交证据未核验");let proceeds=p.qty*price;ledger.cash+=proceeds-S25.fee(proceeds,true);ledger.nav=ledger.cash;ledger.peak=Math.max(ledger.peak,ledger.nav);if(1-ledger.nav/ledger.peak>=.1-1e-12)ledger.paused=true;evt("SELL_SIMULATED",{code:p.code,date:i.date,qty:p.qty,price,intent:i});ledger.position=null;intent=null;$("sellProof").checked=false;persist();clearResults();put("status","模拟退出已记录")};
$("failSell").onclick=()=>{if(intent?.side!=="SELL"||!ledger.position||!confirm("确认未成交，保留持仓并顺延？"))return;ledger.position.pending=intent.reason;evt("SELL_UNFILLED",{intent});intent=null;persist();clearResults()};
$("export").onclick=()=>{let b=new Blob([JSON.stringify({version:1,arm,ledger,intent},null,2)],{type:"application/json"}),url=URL.createObjectURL(b),a=document.createElement("a");a.href=url;a.download="h520-"+arm.toLowerCase()+"-"+today()+".json";a.click();setTimeout(()=>URL.revokeObjectURL(url),2000)};
$("restore").onchange=async()=>{let f=$("restore").files[0];$("restore").value="";if(!f||f.size>2e6||factorBusy)return;try{let v=JSON.parse(await f.text());if(v.version!==1||(v.arm||"S25")!==arm)throw Error("备份与当前策略不匹配");let l=S25.load(JSON.stringify(v.ledger)),i=v.intent;if(i&&(!S25.valid(i.code)||!iso(i.date)||!Number.isFinite(i.created)||!["BUY","SELL"].includes(i.side)))throw Error("委托无效");if(i&&i.side==="BUY"&&S25.intentWeight(i,arm)===null)throw Error("备份仓位不匹配");if(!confirm("恢复将替换 "+armName(arm)+" 账本。确认？"))return;ledger=l;intent=i||null;storageOK=true;persist();clearResults();put("holdingMsg","已恢复本机影子账本")}catch(e){put("holdingMsg","恢复失败："+e.message)}};
try{globalThis.H520Research?.init(dateTime,renderPlan)}catch(e){console.error('Research module unavailable');put('researchMsg','研究模块不可用；S25保持独立')}renderCodes();renderHolding();session();controls();