(function(root,factory){const m=factory();if(typeof module==="object"&&module.exports)module.exports=m;else root.H520Research=m})(typeof globalThis!=="undefined"?globalThis:this,function(){
"use strict";
const KEY="H520_ADV_RESEARCH_OBSERVATIONS_V1";
const iso=x=>typeof x==="string"&&/^\d{4}-\d{2}-\d{2}$/.test(x);
const valid=x=>typeof x==="string"&&/^(60[0135]|00[0-3])\d{3}$/.test(x);
const short=x=>String(x||"").replace(/^(sh|sz)\./,"");
const pos=x=>typeof x==="number"&&Number.isFinite(x)&&x>0;
const pct=x=>(100*x).toFixed(2)+"%";
const fresh=()=>({version:1,observations:[],plans:[]});
function load(raw){
 if(!raw)return fresh();const x=JSON.parse(raw);
 if(x.version!==1||!Array.isArray(x.observations)||!Array.isArray(x.plans))throw Error("研究记录损坏");
 let prev=null;
 for(const o of x.observations){
  if(!iso(o.date)||!iso(o.next)||o.next<=o.date||!Number.isInteger(o.segment)||o.segment<1||typeof o.fingerprint!=="string"||!(o.code===null&&o.adv===null||valid(o.code)&&pos(o.adv)))throw Error("研究日期或信号损坏");
  if(prev&&(o.date<=prev.date||o.segment<prev.segment||o.segment>prev.segment+1||(o.segment===prev.segment&&o.date!==prev.next)))throw Error("研究序列不连续");
  prev=o;
 }return x;
}
function observation(p,now){
 if(!p||!p.evaluated||!p.ranking_available||p.data_freshness!=="REQUESTED_SESSION"||!["PRIMARY","RETRY","BACKUP"].includes(p.provider_mode)||!iso(p.date)||!iso(p.next_session)||p.next_session<=p.date||!Array.isArray(p.session_dates)||!p.session_dates.includes(p.date)||!Array.isArray(p.stocks)||!Array.isArray(p.input_codes)||p.available_count!==p.input_codes.length||p.stocks.length!==p.input_codes.length)return null;
 if(!Array.isArray(p.future_sessions)||p.future_sessions[0]!==p.next_session)return null;
 const a=[...p.input_codes].sort(),b=p.stocks.map(s=>short(s.code)).sort();
 if(JSON.stringify(a)!==JSON.stringify(b)||!a.every(valid)||new Set(a).size!==a.length)return null;
 if(typeof now!=="string"||now.slice(0,10)!==p.date||now<p.date+"T16:00:00"||now>=p.next_session+"T09:25:00")return null;
 const c=short(p.consensus_code)||null, row=c?p.stocks.find(s=>short(s.code)===c):null;
 if(c&&(!valid(c)||!row||!pos(row.amount20_proxy)||!pos(row.raw_close)))return null;
 const hashes=p.stocks.map(s=>[short(s.code),s.raw_sha256||"",s.factor_sha256||""]).sort((x,y)=>x[0].localeCompare(y[0]));
 const fingerprint=JSON.stringify([p.date,p.next_session,a,c,row?row.amount20_proxy:null,row?row.raw_close:null,hashes]);
 return {date:p.date,next:p.next_session,code:c,adv:row?row.amount20_proxy:null,close:row?row.raw_close:null,provider:p.provider_mode,fingerprint,input_codes:a,hashes,request_id:p.request_id||null,observedAt:now};
}
function append(state,o,restart=false){
 if(!o)throw Error("仅当日新鲜完整扫描可记录");
 const list=state.observations,last=list[list.length-1];
 if(last&&o.date===last.date){if(o.fingerprint!==last.fingerprint)throw Error("当日已记录不同名单/数据；不覆盖");return state}
 if(last&&o.date<last.date)throw Error("禁止回填历史");
 const missing=!!last&&o.date!==last.next;
 if(missing&&!restart)throw Error("缺失交易日，必须新开观察段");
 if(restart&&!missing)throw Error("仅缺日时允许新开观察段");
 return {...state,observations:[...list,{...o,segment:last?last.segment+(missing?1:0):1}]};
}
function metrics(state,o){
 if(!o||!o.code)return null;
 const list=state.observations,last=list[list.length-1];
 if(!last||last.date!==o.date||last.fingerprint!==o.fingerprint)return null;
 const prior=list.slice(0,-1).filter(x=>x.segment===last.segment);
 const indices=prior.map((x,i)=>x.code?i:-1).filter(i=>i>=0);
 const past=indices.slice(-60).map(i=>prior[i].adv);
 const p=past.length>=20?(past.filter(x=>x<o.adv).length+.5*past.filter(x=>x===o.adv).length)/past.length:.5;
 const gap=indices.length?prior.length-indices[indices.length-1]:null;
 const g=gap===null||gap>=5?1:gap>=3?.5:.25;
 return {p,g,gap,count:past.length,adv:.125+.25*p,combo:(.125+.25*p)*g,base:.25,segment:last.segment,warmup:past.length<20};
}
function budget(cash,close,upper,w,bps=50){
 if(!Number.isFinite(cash)||cash<0||!pos(close)||!pos(upper)||Math.abs(upper*100-Math.round(upper*100))>1e-7||!Number.isFinite(w)||w<0||w>1)return null;
 const limit=Math.min(Math.floor(close*110+.50000001)/100,upper),cap=cash*w;
 let qty=Math.floor(cap/(limit*100))*100;
 const fee=v=>Math.max(v*bps/10000,Math.max(5,v*.0003)+v*.00051);
 while(qty>0&&qty*limit+fee(qty*limit)>cap+1e-8)qty-=100;
 return {qty,limit,weight:w,cash,estimatedCost:qty?qty*limit+fee(qty*limit):0,bps};
}
let state=null,current=null,clock=null,broken=false;
const el=id=>document.getElementById(id),out=(id,s)=>{if(el(id))el(id).textContent=s},show=(id,x)=>{if(el(id))el(id).hidden=!x};
function save(next){
 // Detect another tab's write; fail closed rather than replace a newer journal.
 const disk=load(localStorage.getItem(KEY));
 if(JSON.stringify(disk)!==JSON.stringify(state))throw Error("其他页面已更新研究记录，请刷新");
 localStorage.setItem(KEY,JSON.stringify(next));state=next;
}
function currentObservation(){return observation(current,clock?clock():null)}
function init(now){
 clock=now;try{state=load(localStorage.getItem(KEY))}catch(e){broken=true;state=fresh();out("researchMsg","研究账本损坏；保留原始数据，暂停记录")}
 el("researchRecord").onclick=()=>{try{const o=currentObservation();if(!o)throw Error("请重新运行当日在线筛选");const last=state.observations.at(-1),missing=last&&o.date>last.date&&o.date!==last.next;
 if(missing&&!confirm("有交易日未记录。保留旧记录，另开研究段并重新预热？"))return;
 save(append(state,o,!!missing));render(current)}catch(e){out("researchMsg",e.message)}};
 for(const id of ["researchCashA","researchCashG","researchHeldA","researchHeldG","researchUpper"])el(id).addEventListener("input",renderPlans);
 el("researchLock").onclick=()=>{try{
 const o=currentObservation(),m=metrics(state,o);
 if(!o||!m)throw Error("先记录当日观察");
 if(clock()>=o.next+"T09:25:00")throw Error("竞价已结束");
 const v=plans(o,m);if(!v)throw Error("核对合法涨停价、各研究账户可用资金及持仓状态");
 if(state.plans.some(x=>x.date===o.date))throw Error("当日研究计划已锁定，不覆盖");
 save({...state,plans:[...state.plans,{date:o.date,next:o.next,code:o.code,metrics:m,arms:v,observedAt:clock(),scope:"MANUAL_COHORT_RESEARCH_ONLY"}]});
 render(current);out("researchMsg","研究计划已记录；不发送委托、不改变S25。")
 }catch(e){out("researchMsg",e.message)}};
 el("researchExport").onclick=()=>{const raw=broken?localStorage.getItem(KEY):JSON.stringify({...state,scope:"MANUAL_COHORT_RESEARCH_ONLY",formal_prospective_credit:false},null,2);if(!raw)return;const u=URL.createObjectURL(new Blob([raw],{type:"application/json"}));const a=document.createElement("a");a.href=u;a.download="H520-ADV-observations.json";a.click();setTimeout(()=>URL.revokeObjectURL(u),1000)};
 render(null);
}
function plans(o,m){
 const upper=Number(el("researchUpper").value),a=Number(el("researchCashA").value),g=Number(el("researchCashG").value);
 if(!el("researchUpper").value||!el("researchCashA").value||!el("researchCashG").value)return null;
 const A=budget(a,o.close,upper,m.adv),G=budget(g,o.close,upper,m.combo);
 if(!A||!G)return null;
 return {ADV:{...A,held:el("researchHeldA").checked,qty:el("researchHeldA").checked?0:A.qty,estimatedCost:el("researchHeldA").checked?0:A.estimatedCost},ADV_GAP:{...G,held:el("researchHeldG").checked,qty:el("researchHeldG").checked?0:G.qty,estimatedCost:el("researchHeldG").checked?0:G.estimatedCost}};
}
function renderPlans(){
 const o=currentObservation(),m=metrics(state||fresh(),o);let v=m?plans(o,m):null;
 const locked=o&&state?.plans.find(x=>x.date===o.date);
 if(locked)v=locked.arms;
 for(const [id,key] of [["researchQtyA","ADV"],["researchQtyG","ADV_GAP"]]){
 const q=v?.[key];out(id,q?(q.held?"已有持仓":q.qty?q.qty+" 股":"不足一手"):"—");
 }
 el("researchLock").disabled=broken||!m||!v||!!locked;
 if(locked)out("researchPlanMsg","已锁定当日研究计划；后续成交需要独立记录。");
 else out("researchPlanMsg",m?"输入独立账户状态及核验涨停价后计算，非真实委托。":"当日未记录有效共振，不生成研究计划。");
}
function render(p){
 if(current?.request_id!==p?.request_id||!p){for(const id of ["researchCashA","researchCashG","researchUpper"])if(el(id))el(id).value="";for(const id of ["researchHeldA","researchHeldG"])if(el(id))el(id).checked=false;if(el("researchDetails"))el("researchDetails").open=false}
 current=p; if(!state||!el("researchRecord"))return;
 const o=currentObservation(),last=state.observations.at(-1);
 const same=!!o&&!!last&&o.date===last.date&&o.fingerprint===last.fingerprint;
 const conflict=!!o&&!!last&&o.date<=last.date&&!same;
 const missing=!!o&&!!last&&o.date>last.date&&o.date!==last.next;
 const m=same?metrics(state,o):null;
 el("researchRecord").disabled=broken||!o||same||conflict;
 el("researchRecord").textContent=missing?"缺日：新开观察段":"记录本日观察";
 out("researchHistory",state.observations.length+" 个观察日");
 out("researchAdv",o?.code?(o.adv/1e8).toFixed(2)+" 亿":"—");
 out("researchRank",m?(m.warmup?"预热 P50 · ":"P"+(m.p*100).toFixed(1)+" · ")+m.count+"/60":"—");
 out("researchGap",m?(m.gap===null?"本段首次信号":m.gap+" 个交易日"):"—");
 out("researchWeightA",m?pct(m.adv):"—");out("researchWeightG",m?pct(m.combo):"—");
 show("researchDetails",!!m);
 out("researchMsg",broken?"研究记录异常，暂停":conflict?"当日记录已存在或日期倒退；禁止覆盖":missing?"存在缺失交易日，需新开观察段":same?(o.code?"已记录 · 手动候选研究":"已记录无共振 · 手动候选研究"):o?"本日在线扫描可记录，包括无信号日。":"仅当日新鲜完整扫描；缓存和历史扫描不计入。");
 renderPlans();
}
return {load,fresh,observation,append,metrics,budget,init,render};
});
