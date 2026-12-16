(function(root,factory){const x=factory();if(typeof module==="object"&&module.exports)module.exports=x;else root.S25=x})(typeof globalThis!=="undefined"?globalThis:this,function(){
const valid=c=>/^(60[0135]|00[0-3])\d{3}$/.test(c);
function codes(s){return [...new Set((String(s).normalize("NFKC").match(/(?<!\d)\d{6}(?!\d)/g)||[]).filter(valid))]}
const fee=(v,s=false,bps=50)=>Math.max(v*bps/10000,Math.max(5,v*.0003)+v*(.00051+(s?.0005:0)));
function plan(cash,close,upper){if(![cash,close,upper].every(Number.isFinite)||cash<0||close<=0||upper<=0||Math.abs(upper*100-Math.round(upper*100))>1e-7)return null;const limit=Math.min(Math.floor(close*110+.50000001)/100,upper),budget=cash*.25;let qty=Math.floor(budget/(limit*100))*100;while(qty>0&&qty*limit+fee(qty*limit)>budget+1e-8)qty-=100;return {limit,qty,budget}}
const arms=["S25","ADV","ADV_GAP"];
function validWeight(arm,w){return Number.isFinite(w)&&(arm==="S25"?w===.25:arm==="ADV"?w>=.125&&w<=.375:arm==="ADV_GAP"?w>=.03125&&w<=.375:false)}
function planArm(cash,close,upper,arm,w){
 if(!validWeight(arm,w))return null;
 if(arm==="S25")return plan(cash,close,upper);
 if(![cash,close,upper].every(Number.isFinite)||cash<0||close<=0||upper<=0||Math.abs(upper*100-Math.round(upper*100))>1e-7)return null;
 const limit=Math.min(Math.floor(close*110+.50000001)/100,upper),budget=cash*w;
 if(!(limit>0))return null;
 let qty=Math.floor(budget/(limit*100))*100;while(qty>0&&qty*limit+fee(qty*limit)>budget+1e-8)qty-=100;
 return {limit,qty,budget};
}
function intentWeight(i,arm){
 if(!i)return null;
 if(arm==="S25")return (!i.arm||i.arm==="S25")&&(i.weight===undefined||i.weight===.25)?.25:null;
 return i.arm===arm&&validWeight(arm,i.weight)?i.weight:null;
}
function stop(entry,mark){return Number.isFinite(entry)&&entry>0&&Number.isFinite(mark)&&mark>0&&mark/entry-1<=-.04+1e-12}
function exitStatus(p,dates,date,row){if(!p)return {label:"空仓"};if(!row||row.code.replace(/^\w+\./,"")!==p.code||!dates.includes(p.date)||!dates.includes(date)||date<p.date||!Number.isFinite(row.adjusted_close)||row.adjusted_close<=0||!Number.isFinite(row.adjust_factor)||row.adjust_factor<=0||row.current_bridge)return {label:"数据待核验"};let n=dates.indexOf(date)-dates.indexOf(p.date)+1;if(n<1)return {label:"日期待核验"};let ret=row.adjusted_close/p.entryAdj-1;let reason=p.pending||((row.is_st&&n>=1)?"ST":n<5&&stop(p.entryAdj,row.adjusted_close)?"STOP4":n>=5?"TIME5":null);return {n,ret,reason,label:reason?(reason==="TIME5"?"到期：核对预先委托；未成交顺延":"退出待执行"):(n===4?"明日第五日收盘竞价":"继续持有")}}
function newLedger(){return {cash:20000,peak:20000,nav:20000,paused:false,position:null,events:[]}}
function load(raw){if(!raw)return newLedger();const v=JSON.parse(raw);if(!v||!Number.isFinite(v.cash)||v.cash<0||!Number.isFinite(v.peak)||v.peak<=0||!Number.isFinite(v.nav)||!Array.isArray(v.events)||typeof v.paused!=="boolean")throw Error("本地账本损坏，停止操作");if(v.position&&(!valid(v.position.code)||!Number.isFinite(v.position.entryAdj)||v.position.entryAdj<=0||!Number.isInteger(v.position.qty)||v.position.qty<=0||v.position.qty%100||!Number.isFinite(v.position.cost)||v.position.cost<=0))throw Error("持仓数据损坏");return v}
function mark(v,price){if(!v.position||!Number.isFinite(price)||price<=0)return;v.nav=v.cash+v.position.cost*price/v.position.entryAdj;v.peak=Math.max(v.peak,v.nav);if(1-v.nav/v.peak>=.1-1e-12)v.paused=true}
function enhanceStrip(data){const hist=new Uint32Array(256),gray=new Uint8Array(data.length/4);for(let i=0,j=0;i<data.length;i+=4,j++){let v=Math.round(.299*data[i]+.587*data[i+1]+.114*data[i+2]);gray[j]=v;hist[v]++}let med=0,sum=0;while(med<255&&(sum+=hist[med])<gray.length/2)med++;const dark=med<128,threshold=dark?Math.max(92,Math.min(180,med+64)):Math.min(165,Math.max(35,med-64));for(let j=0;j<gray.length;j++){let v=(dark?gray[j]>=threshold:gray[j]<=threshold)?0:255,i=j*4;data[i]=data[i+1]=data[i+2]=v;data[i+3]=255}return data}
function verifiedCache(report,date,input,holding){if(!report||!report.evaluated||!report.ranking_available||report.date!==date||String(report.holding_code||"")!==String(holding||"")||report.data_freshness!=="REQUESTED_SESSION"||!["PRIMARY","RETRY","BACKUP"].includes(report.provider_mode)||!Array.isArray(report.input_codes)||!Array.isArray(report.stocks)||report.available_count!==input.length||report.stocks.length!==input.length)return null;const a=[...input].sort(),b=[...report.input_codes].sort(),c=report.stocks.map(s=>String(s.code||"").replace(/^(sh|sz)\./,"")).sort();if(JSON.stringify(a)!==JSON.stringify(b)||JSON.stringify(a)!==JSON.stringify(c)||!a.every(valid)||new Set(a).size!==a.length)return null;return report}
function fillError(i,cash,price,qty,proof,now,arm='S25'){
 if(!i||i.side!=="BUY"||!valid(i.code)||!Number.isFinite(i.limit)||i.limit<=0||!Number.isInteger(i.qty)||i.qty<=0||i.qty%100!==0)return "没有有效买入委托";
 if(typeof now!=="string"||now.slice(0,10)!==i.date||now<i.date+"T09:25:00")return "仅在成交日竞价结束后记录";
 if(!Number.isFinite(price)||price<=0||price>i.limit+1e-8)return "成交价须大于0且不超过委托上限";
 if(!Number.isInteger(qty)||qty<=0||qty%100!==0)return "成交股数须为100股的整数倍";
 if(qty>i.qty)return "成交股数不能超过原委托 "+i.qty+" 股";
 const weight=intentWeight(i,arm);if(weight===null)return "委托策略或仓位不匹配";
 if(!Number.isFinite(cash)||cash<0||price*qty+fee(price*qty)>cash*weight+1e-8)return "成交超出已锁定预算";
 if(!proof)return "请核对并勾选竞价成交证据";
 return null;
}
function entryFactor(report,code,date){
 if(!valid(code)||!report||report.date!==date||report.calendar_verified!==true||!Array.isArray(report.session_dates)||!report.session_dates.includes(date)||report.session_dates.at(-1)!==date||!Array.isArray(report.input_codes)||!verifiedCache(report,date,report.input_codes,report.holding_code||""))return null;
 const row=(report.holding_data?.code?.replace(/^(sh|sz)\./,"")===code?report.holding_data:report.stocks.find(r=>r.code?.replace(/^(sh|sz)\./,"")===code));
 if(!row||row.is_trading!==true||row.is_st!==false||row.current_bridge!==false||!Number.isFinite(row.adjust_factor)||row.adjust_factor<=0||!Number.isFinite(row.raw_close)||row.raw_close<=0||!Number.isFinite(row.adjusted_close)||Math.abs(row.adjusted_close/(row.raw_close*row.adjust_factor)-1)>1e-8||!/^[a-f0-9]{64}$/.test(row.raw_sha256||"")||!/^[a-f0-9]{64}$/.test(row.factor_sha256||""))return null;
 return {factor:row.adjust_factor,row,provider:report.provider_mode,request_id:report.request_id,date,raw_sha256:row.raw_sha256,factor_sha256:row.factor_sha256};
}
return {valid,codes,fee,plan,stop,exitStatus,newLedger,load,mark,enhanceStrip,verifiedCache,fillError,entryFactor,arms,validWeight,planArm,intentWeight}
});