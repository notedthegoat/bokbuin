'use strict';
const $=id=>document.getElementById(id);
const storage={get(k){try{return localStorage.getItem(k)}catch{return null}},set(k,v){try{localStorage.setItem(k,v)}catch{}}};
const set=(id,val)=>{const e=$(id);if(e.textContent!==val)e.textContent=val};
const ko=(n,d=0)=>new Intl.NumberFormat('ko-KR',{minimumFractionDigits:d,maximumFractionDigits:d}).format(n);
const kst=new Intl.DateTimeFormat('ko-KR',{hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23',timeZone:'Asia/Seoul'});
const stamp=n=>n?kst.format(n)+' KST':'';
const day=new Intl.DateTimeFormat('ko-KR',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23',timeZone:'Asia/Seoul'});
const all={TQQQ:'NASDAQ:TQQQ',SOXL:'AMEX:SOXL',BTC:'UPBIT:BTCKRW'};
const clock=()=>Date.now();
const positive=x=>Number.isFinite(+x)&&+x>0;
const source={up:null,bn:null,fx:null};
const TTL={up:45000,bn:25000,fx:48*3600*1000};
const ready=(x,t)=>x&&clock()-x.ts<TTL[t];
function calc(up,bn,fx){return [up,bn,fx].every(positive)?(up/(bn*fx)-1)*100:null}
function setSample(name,p,ts,extra={}){
 if(!positive(p)||!positive(ts)||ts>clock()+120000||ts<(source[name]?.ts??0))return false;
 source[name]={p:+p,ts:+ts,...extra};return true;
}
function side(id,n){const el=$(id);el.classList.toggle('positive',n!==null&&n>0);el.classList.toggle('negative',n!==null&&n<0)}
function render(){
 const {up,bn,fx}=source, u=ready(up,'up'), b=ready(bn,'bn'), f=ready(fx,'fx');
 const p=u&&b&&f?calc(up.p,bn.p,fx.p):null;
 const pp=p===null?'—':(p>0?'+':'')+ko(p,2)+'%';
 const upText=up?'₩'+ko(up.p):'—';
 set('clock',kst.format(clock()));
 set('up-price',upText);
 set('premium',pp);
 const daily=Number.isFinite(up?.pct)?up.pct:null;
 const dailyText=daily===null?'—':(daily>0?'+':'')+ko(daily,2)+'%';
 set('btc-daily',dailyText);side('btc-daily',daily);
 if($('d-up-change')){set('d-up-change',dailyText);side('d-up-change',daily)}
 set('btc-status',!navigator.onLine?'오프라인':u?(b?(f?'실시간 체결':'환율 확인 중'):'바이낸스 연결 중'):up?'업비트 마지막 시세':upCtl.fail?'업비트 재연결 중':'업비트 연결 중');
 set('d-up',upText);set('d-bn',bn?ko(bn.p,2)+' USDT':'—');set('d-fx',fx?ko(fx.p,2)+' 원':'—');set('d-pr',pp);side('d-pr',p);
 set('t-up',up?(u?'':'지연 · ')+stamp(up.ts):'연결 대기');
 set('t-bn',bn?(b?'':'지연 · ')+stamp(bn.ts):'연결 대기');
 set('t-fx',fx?(f?'':'오래된 환율 · ')+day.format(fx.ts)+' KST':'일일 환율 대기');
 set('t-pr',p===null?'세 가격이 모두 들어와야 계산':'일일 환율 적용');
}
async function json(url,ms=9500){
 const a=new AbortController(),t=setTimeout(()=>a.abort(),ms);
 try{const r=await fetch(url,{signal:a.signal,credentials:'omit',cache:'no-store'});if(!r.ok)throw new Error('HTTP '+r.status);return await r.json()}finally{clearTimeout(t)}
}
function stream(url,onopen,onmessage,minDelay,whenOpen){
 const x={socket:null,last:0,lastMsg:0,fail:0,retry:0,blocked:0};
 function schedule(){if(!x.retry&&navigator.onLine&&!document.body.classList.contains('launch')){const delay=Math.max(minDelay,Math.min(60000,1500*2**Math.min(x.fail,6)),x.blocked-clock(),minDelay-(clock()-x.last));x.retry=setTimeout(()=>{x.retry=0;open()},delay)}}
 function open(){
  if(!navigator.onLine||document.hidden||x.socket||document.body.classList.contains('launch'))return;
  if(clock()<x.blocked||clock()-x.last<minDelay){schedule();return}
  x.last=clock();
  let sock;try{sock=new WebSocket(url)}catch{x.fail++;schedule();return}
  x.socket=sock;x.lastMsg=0;sock.binaryType='arraybuffer';
  const guard=setTimeout(()=>{if(sock.readyState===0)sock.close()},12000);
  sock.onopen=()=>{clearTimeout(guard);if(onopen)sock.send(onopen);whenOpen?.()};
  sock.onmessage=ev=>{try{const d=JSON.parse(typeof ev.data==='string'?ev.data:new TextDecoder().decode(ev.data));if(onmessage(d)){x.lastMsg=clock();x.fail=0}}catch{}};
  sock.onerror=()=>{if(sock.readyState<2)sock.close()};
  sock.onclose=()=>{clearTimeout(guard);if(x.socket===sock)x.socket=null;x.fail++;schedule()};
 }
 x.open=open;
 x.stall=()=>{if(x.socket?.readyState===1&&clock()-(x.lastMsg||x.last)>55000)x.socket.close()};
 return x;
}
const upCtl=stream('wss://api.upbit.com/websocket/v1',JSON.stringify([{ticket:'bokbuin-market-board'},{type:'ticker',codes:['KRW-BTC']},{type:'candle.1s',codes:['KRW-BTC']},{type:'candle.1m',codes:['KRW-BTC']},{format:'DEFAULT'}]),d=>d.type==='candle.1s'?upbitSecond(d,true):d.type==='candle.1m'?takeMinute(d,true):d.code==='KRW-BTC'&&setSample('up',d.trade_price,d.trade_timestamp||d.timestamp,{pct:Number.isFinite(d.signed_change_rate)?d.signed_change_rate*100:null}),15000,()=>{if(minuteSvg){minuteNeedsHistory=true;refreshMinutes()}});
const bnCtl=stream('wss://data-stream.binance.vision/ws/btcusdt@miniTicker',null,d=>d.s==='BTCUSDT'&&setSample('bn',d.c,d.E),6000);
let lastUpRest=0,lastBnRest=0,upBusy=false,bnBusy=false;
function reserveUpRest(){
 if(!navigator.onLine||document.hidden||clock()-Math.max(lastUpRest,upCtl.last)<11000)return false;
 lastUpRest=clock();
 upCtl.blocked=Math.max(upCtl.blocked,lastUpRest+11000);
 return true;
}
async function fallback(){
 if(document.hidden||!navigator.onLine)return;
 if(!ready(source.up,'up')&&upCtl.fail>0&&!upBusy&&clock()-upCtl.last>12000&&clock()-lastUpRest>=25000&&reserveUpRest()){
  upBusy=true;
  try{const d=(await json('https://api.upbit.com/v1/ticker?markets=KRW-BTC'))[0];if(d?.market==='KRW-BTC')setSample('up',d.trade_price,d.trade_timestamp||d.timestamp,{pct:Number.isFinite(d.signed_change_rate)?d.signed_change_rate*100:null})}catch{}finally{upBusy=false}
 }
 if(!ready(source.bn,'bn')&&bnCtl.fail>0&&!bnBusy&&clock()-lastBnRest>=20000){
  lastBnRest=clock();bnBusy=true;
  try{const d=await json('https://data-api.binance.vision/api/v3/ticker/24hr?symbol=BTCUSDT');if(d.symbol==='BTCUSDT')setSample('bn',d.lastPrice,d.closeTime)}catch{}finally{bnBusy=false}
 }
}
let fxBusy=false,lastFx=0;
try{const c=JSON.parse(storage.get('bok-fx-v1'));if(c)setSample('fx',c.p,c.ts,{next:c.next})}catch{}
async function fetchFx(){
 if(!navigator.onLine||document.hidden||fxBusy||clock()-lastFx<60*60*1000||source.fx?.next>clock())return;
 fxBusy=true;lastFx=clock();
 try{const d=await json('https://open.er-api.com/v6/latest/USD');
 if(d.result==='success'&&d.base_code==='USD'){
  const ts=+d.time_last_update_unix*1000,next=+d.time_next_update_unix*1000;
  if(setSample('fx',d.rates?.KRW,ts,{next:positive(next)?next:ts+86400000}))storage.set('bok-fx-v1',JSON.stringify(source.fx));
 }}catch{}finally{fxBusy=false}
}
let theme=storage.get('bok-theme')==='light'?'light':'dark', selected=null, pendingInstall=null;
function applyTheme(){
 document.documentElement.dataset.theme=theme;
 document.querySelector('meta[name="theme-color"]').content=theme==='dark'?'#0b1410':'#f4f5ed';
 $('theme').setAttribute('aria-label',theme==='dark'?'라이트 모드로 전환':'다크 모드로 전환');
}
function widget(target,symbol,chart=false,period=null){
 const root=document.createElement('div');root.className='tradingview-widget-container';
 const inner=document.createElement('div');inner.className='tradingview-widget-container__widget';
 const error=document.createElement('a');error.className='widget-fallback';error.href='https://www.tradingview.com/symbols/'+symbol.replace(':','-')+'/';error.target='_blank';error.rel='noopener noreferrer';error.textContent='TradingView에서 시세 보기';
 inner.append(error);
 const credit=document.createElement('a');credit.className='widget-link';credit.href=error.href;credit.target='_blank';credit.rel=error.rel;credit.textContent='TradingView';
 const script=document.createElement('script');script.type='text/javascript';script.async=true;
 script.src='https://s3.tradingview.com/external-embedding/embed-widget-'+(chart?'symbol-overview':'single-quote')+'.js';
 script.textContent=JSON.stringify(chart?{
  symbols:[[symbol.split(':')[1],symbol+'|'+(period?.[2]||'1d').toUpperCase()]],chartOnly:false,width:'100%',height:'100%',
  locale:'kr',colorTheme:theme,autosize:true,isTransparent:false,backgroundColor:theme==='dark'?'#131f18':'#fffef8',widgetFontColor:theme==='dark'?'#f2f6ea':'#18251a',fontColor:theme==='dark'?'#c9d7ce':'#4d6554',gridLineColor:theme==='dark'?'#314334':'#dbe3d7',upColor:theme==='dark'?'#ff8583':'#b9222a',downColor:theme==='dark'?'#86b8ff':'#174eab',headerFontSize:'large',showVolume:true,showMA:false,hideDateRanges:!!period,
  hideMarketStatus:false,hideSymbolLogo:true,scalePosition:'right',scaleMode:'Normal',fontSize:'11',changeMode:'no-values',chartType:'candlesticks',borderUpColor:theme==='dark'?'#ff8583':'#b9222a',borderDownColor:theme==='dark'?'#86b8ff':'#174eab',wickUpColor:theme==='dark'?'#ff8583':'#b9222a',wickDownColor:theme==='dark'?'#86b8ff':'#174eab',volumeUpColor:theme==='dark'?'#ff858380':'#b9222a80',volumeDownColor:theme==='dark'?'#86b8ff80':'#174eab80',
  dateRanges:period?[period[2]+'|'+period[0]]:['1d|5','5d|15','1m|60','3m|1D','12m|1D'],timeHoursFormat:'24-hours',lineWidth:2
 }:{symbol,width:'100%',colorTheme:theme,isTransparent:true,locale:'kr'});
 root.append(inner,credit,script);target.replaceChildren(root);
 const obs=new MutationObserver(()=>{const frame=inner.querySelector('iframe');if(frame){frame.addEventListener('load',()=>error.remove(),{once:true});obs.disconnect()}});
 obs.observe(inner,{childList:true,subtree:true});
 script.addEventListener('error',()=>{error.textContent='위젯 연결 불가 · TradingView에서 보기';obs.disconnect()},{once:true});
 setTimeout(()=>obs.disconnect(),15000);
}
let tvModule=null;
function quotes(){
 if(document.body.classList.contains('launch'))return;
 const tag='tv-tickers';
 for(const [id,code] of [['q-tqqq','TQQQ'],['q-soxl','SOXL']]){
  const target=$(id);if(target.querySelector(tag))continue;
  const quote=document.createElement(tag);
  quote.setAttribute('symbols',all[code]);
  quote.setAttribute('direction','horizontal');
  quote.setAttribute('item-size','compact');
  quote.setAttribute('hide-chart','');
  quote.setAttribute('aria-label',code+' 현재가 및 등락률');
  quote.addEventListener('tv-link-open',e=>{e.preventDefault();e.stopPropagation();detail(code)});
  const tap=document.createElement('button');tap.className='quote-hit';tap.type='button';tap.setAttribute('aria-label',code+' 상세 열기');tap.addEventListener('click',()=>detail(code));
  target.replaceChildren(quote,tap);
 }
 if(!tvModule){
  tvModule=document.createElement('script');tvModule.type='module';tvModule.src='https://widgets.tradingview-widget.com/w/en/tv-tickers.js';
  tvModule.addEventListener('error',()=>{
   for(const id of ['q-tqqq','q-soxl']){
    const t=$(id);const failed=t.querySelector(tag);if(!failed)continue;
    const note=document.createElement('span');note.className='widget-fallback';note.textContent='시세 연결 안 됨 · 상세에서 확인';failed.replaceWith(note);
   }
  },{once:true});
  document.head.append(tvModule);
 }
}
// Chart periods are distinct from the quote refresh cadence.
const chartPeriods=[
 ['1S','1초봉'],['1','1분봉','1d'],['3','3분봉','1d'],['5','5분봉','1d'],
 ['15','15분봉','5d'],['30','30분봉','5d'],['240','240분봉','1m'],['1D','일봉','3m']
];
const chartChoice={TQQQ:'5',SOXL:'5',BTC:'5'};
const chartEl=$('detail-chart');
const periods=document.createElement('div');
periods.className='periods';
periods.setAttribute('role','group');
periods.setAttribute('aria-label','캔들 주기');
const intervalNote=document.createElement('p');
intervalNote.className='period-note note';
intervalNote.id='period-note';
chartEl.before(periods,intervalNote);
const intervalCSS=document.createElement('style');
intervalCSS.textContent=`
 .periods{display:grid;grid-template-columns:repeat(8,minmax(0,1fr));gap:6px;margin:.7rem 0 .45rem}
 .periods button{min-width:0;min-height:36px;border:1px solid currentColor;border-radius:8px;padding:.3em .1em;color:inherit;background:transparent;font:inherit;font-size:clamp(11px,2.8vw,13px);font-weight:700}
 .periods button[aria-pressed=true]{background:#42614a;color:#fff;border-color:#42614a}
 .periods button:disabled{opacity:.42;cursor:not-allowed}
 .period-note{margin:.2rem 0 .55rem}
 .second-candles{height:100%;display:flex;flex-direction:column;padding:12px;box-sizing:border-box}
 .second-candles p{margin:0;font-size:.8em}
 .second-candles svg{width:100%;height:100%;min-height:170px}
 .minute-candles p+p{margin-top:4px;font-variant-numeric:tabular-nums}
 .minute-candles strong{font-weight:700}
 @media(max-width:570px){.periods{grid-template-columns:repeat(4,minmax(0,1fr))}}
`;
document.head.append(intervalCSS);
for(const [value,label] of chartPeriods){
 const button=document.createElement('button');button.type='button';button.textContent=label;
 button.dataset.interval=value;button.setAttribute('aria-pressed','false');
 button.addEventListener('click',()=>{if(selected&&chartChoice[selected]!==value){chartChoice[selected]=value;drawDetailChart(selected)}});
 periods.append(button);
}

const secBars=new Map();
let secHistoryAt=0,secHistoryBusy=false,secHistError=false,secSvg=null,secStatus=null,lastSecondStream=0;
const svgNS='http://www.w3.org/2000/svg';
function upbitSecond(d,isStream=false){
 if(isStream&&(d.type!=='candle.1s'||d.code!=='KRW-BTC'))return false;
 if(!isStream&&d.market!=='KRW-BTC')return false;
 const ts=Date.parse(String(d.candle_date_time_utc).replace(/Z$/,'')+'Z');
 const [o,h,l,c]=[d.opening_price,d.high_price,d.low_price,d.trade_price].map(Number);
 if(!Number.isFinite(ts)||![o,h,l,c].every(positive)||h<Math.max(o,c,l)||l>Math.min(o,c))return false;
 const old=secBars.get(ts), update=Number(d.timestamp)||0;
 if(old&&(old.isStream&&!isStream||old.update>update))return true;
 secBars.set(ts,{ts,o,h,l,c,isStream,update});
 if(isStream)lastSecondStream=clock();
 const cutoff=clock()-180000;
 for(const key of secBars.keys())if(key<cutoff)secBars.delete(key);
 renderSeconds();
 return true;
}
function secNode(tag,attrs,value){
 const node=document.createElementNS(svgNS,tag);
 for(const [k,v] of Object.entries(attrs))node.setAttribute(k,v);
 if(value!==undefined)node.textContent=value;
 return node;
}
function renderSeconds(){
 if(!secSvg||!secStatus||selected!=='BTC'||chartChoice.BTC!=='1S')return;
 const end=Math.floor(clock()/1000)*1000;
 const start=end-59000;
 const points=[...secBars.values()].filter(v=>v.ts>=start&&v.ts<=end).sort((a,b)=>a.ts-b.ts);
 secStatus.textContent=points.length
  ? '업비트 KRW-BTC · 최근 60초 · 마지막 캔들 '+stamp(points.at(-1).ts)
  : !navigator.onLine?'오프라인 · 업비트 초봉을 연결할 수 없어요'
  : secHistError&&clock()-lastSecondStream>18000?'업비트 연결 대기 · 수신한 초봉이 아직 없어요'
  : '업비트 1초봉을 불러오는 중';
 if(!points.length){if(secSvg.childNodes.length)secSvg.replaceChildren();return}
 const dark=theme==='dark',up=dark?'#ff8583':'#b9222a',down=dark?'#86b8ff':'#174eab',fg=dark?'#c9d7ce':'#4d6554',grid=dark?'#314334':'#dbe3d7';
 const hi=Math.max(...points.map(v=>v.h)),lo=Math.min(...points.map(v=>v.l));
 const pad=Math.max(1000,(hi-lo)*.12),min=lo-pad,max=hi+pad;
 const y=p=>16+172*(max-p)/(max-min);
 const nodes=[];
 for(let i=0;i<4;i++){
  const row=16+i*(172/3),price=max-i*(max-min)/3;
  nodes.push(secNode('line',{x1:8,x2:340,y1:row,y2:row,stroke:grid}),secNode('text',{x:346,y:row+3,fill:fg,'font-size':10},ko(price)));
 }
 for(const v of points){
  const x=10+(v.ts-start)/1000*5.5, color=v.c>=v.o?up:down;
  nodes.push(secNode('line',{x1:x,x2:x,y1:y(v.h),y2:y(v.l),stroke:color,'stroke-width':1.15}),
   secNode('rect',{x:x-1.65,y:Math.min(y(v.o),y(v.c)),width:3.3,height:Math.max(1.6,Math.abs(y(v.o)-y(v.c))),fill:color}));
 }
 const lab=ts=>kst.format(ts);
 nodes.push(secNode('text',{x:8,y:210,fill:fg,'font-size':10},lab(start)),secNode('text',{x:340,y:210,fill:fg,'font-size':10,'text-anchor':'end'},lab(end)+' KST'));
 secSvg.replaceChildren(...nodes);
}
async function getSecondHistory(){
 if(secHistoryBusy||clock()-secHistoryAt<12000||!reserveUpRest())return;
 secHistoryBusy=true;secHistoryAt=clock();secHistError=false;
 try{
  const bars=await json('https://api.upbit.com/v1/candles/seconds?market=KRW-BTC&count=100',7000);
  if(!Array.isArray(bars))throw new Error('invalid candles');
  for(const bar of bars)upbitSecond(bar);
 }catch{secHistError=true}
 finally{secHistoryBusy=false;if(!secHistError)secondNeedsHistory=false;renderSeconds()}
}
// Upbit minute candles are actual trade candles, not samples of the quote ticker.
const minuteBars=new Map();
let minuteSvg=null,minuteStatus=null,minuteOhlc=null,minutePaint='',minuteStreamAt=0;
let minuteNeedsHistory=false,minuteHistoryBusy=false,minuteHistoryFailed=false,minuteRetryAt=0,secondNeedsHistory=false;
const minuteBoundary=()=>Math.floor(clock()/60000)*60000;
function takeMinute(d,stream=false,draw=true){
 if(!d||(stream?(d.type!=='candle.1m'||d.code!=='KRW-BTC'):d.market!=='KRW-BTC'))return false;
 const ts=Date.parse(String(d.candle_date_time_utc).replace(/Z$/,'')+'Z');
 const [o,h,l,c]=[d.opening_price,d.high_price,d.low_price,d.trade_price].map(Number);
 if(!Number.isFinite(ts)||ts%60000!==0||ts>minuteBoundary()+60000||![o,h,l,c].every(positive)||h<Math.max(o,c)||l>Math.min(o,c))return false;
 const old=minuteBars.get(ts), update=Number(d.timestamp)||0;
 if(stream)minuteStreamAt=clock();
 // Backfill missing candles, including after reconnect. For the current bar,
 // a received live event outranks the HTTP snapshot. For elapsed candles a
 // new history request repairs an incomplete candle left by disconnection.
 if(!old||(stream?(!old.stream||update>=old.update):ts<minuteBoundary()||!old.stream)){
  minuteBars.set(ts,{ts,o,h,l,c,stream,update});
 }
 for(const key of minuteBars.keys())if(key<minuteBoundary()-90*60000)minuteBars.delete(key);
 if(draw)renderMinutes();
 return true;
}
function renderMinutes(){
 if(!minuteSvg||selected!=='BTC'||chartChoice.BTC!=='1')return;
 const end=minuteBoundary(),start=end-59*60000;
 const bars=[...minuteBars.values()].filter(b=>b.ts>=start&&b.ts<=end).sort((a,b)=>a.ts-b.ts);
 const latest=bars.at(-1),active=latest?.ts===end;
 const live=upCtl.socket?.readyState===1&&minuteStreamAt>=upCtl.last&&clock()-minuteStreamAt<55000;
 const state=!navigator.onLine?'오프라인':live?'실시간 수신':minuteHistoryFailed?'연결 재시도 중':latest?'실시간 연결 대기':'분봉 불러오는 중';
 const shown=latest?state+' · 마지막 봉 '+kst.format(latest.ts).slice(0,5)+' KST'+(active?' (진행 중)':'') : state;
 if(minuteStatus.textContent!==shown)minuteStatus.textContent=shown;
 const ohlc=latest?'시가 '+ko(latest.o)+'  ·  고가 '+ko(latest.h)+'  ·  저가 '+ko(latest.l)+'  ·  종가 '+ko(latest.c):'';
 if(minuteOhlc.textContent!==ohlc)minuteOhlc.textContent=ohlc;
 const key=JSON.stringify([theme,end,bars.map(b=>[b.ts,b.o,b.h,b.l,b.c])]);
 if(key===minutePaint)return;
 minutePaint=key;
 if(!latest){minuteSvg.replaceChildren();return}
 const dark=theme==='dark',up=dark?'#ff8583':'#b9222a',down=dark?'#86b8ff':'#174eab',fg=dark?'#c9d7ce':'#4d6554',grid=dark?'#314334':'#dbe3d7';
 const hi=Math.max(...bars.map(v=>v.h)),lo=Math.min(...bars.map(v=>v.l));
 const pad=Math.max(1000,(hi-lo)*.11),min=lo-pad,max=hi+pad;
 const y=p=>16+166*(max-p)/(max-min);
 const nodes=[];
 for(let i=0;i<4;i++){
  const row=16+i*(166/3),price=max-i*(max-min)/3;
  nodes.push(secNode('line',{x1:8,x2:336,y1:row,y2:row,stroke:grid}),secNode('text',{x:342,y:row+3,fill:fg,'font-size':10},ko(price)));
 }
 for(const v of bars){
  const x=10+(v.ts-start)/60000*5.45,color=v.c>=v.o?up:down;
  nodes.push(secNode('line',{x1:x,x2:x,y1:y(v.h),y2:y(v.l),stroke:color,'stroke-width':1.2}),
   secNode('rect',{x:x-1.65,y:Math.min(y(v.o),y(v.c)),width:3.3,height:Math.max(1.6,Math.abs(y(v.o)-y(v.c))),fill:color,'data-candle':v.ts,'data-close':v.c}));
 }
 const label=ts=>kst.format(ts).slice(0,5);
 nodes.push(secNode('text',{x:8,y:208,fill:fg,'font-size':10},label(start)),secNode('text',{x:336,y:208,fill:fg,'font-size':10,'text-anchor':'end'},label(end)+' KST'));
 minuteSvg.replaceChildren(...nodes);
}
async function refreshMinutes(){
 if(!minuteSvg||!minuteNeedsHistory||minuteHistoryBusy||clock()<minuteRetryAt||!reserveUpRest())return;
 minuteHistoryBusy=true;minuteNeedsHistory=false;
 try{
  const bars=await json('https://api.upbit.com/v1/candles/minutes/1?market=KRW-BTC&count=60',7000);
  if(!Array.isArray(bars)||!bars.length)throw new Error('invalid candles');
  for(const bar of bars)takeMinute(bar,false,false);
  minuteHistoryFailed=false;
 }catch{minuteHistoryFailed=true;minuteNeedsHistory=true;minuteRetryAt=clock()+30000}
 finally{minuteHistoryBusy=false;renderMinutes()}
}
function drawDetailChart(code){
 const frame=chartChoice[code];
 secSvg=null;secStatus=null;minuteSvg=null;minuteStatus=null;minuteOhlc=null;
 for(const button of periods.querySelectorAll('button')){
  button.disabled=code!=='BTC'&&button.dataset.interval==='1S';
  button.setAttribute('aria-pressed',String(button.dataset.interval===frame));
  if(button.disabled){button.title='현재 시세 공급원은 ETF 1초봉을 제공하지 않아요';button.setAttribute('aria-describedby','period-note')}
  else{button.removeAttribute('title');button.removeAttribute('aria-describedby')}
 }
 intervalNote.textContent=code==='BTC'?(frame==='1S'?'체결이 없는 초에는 캔들을 그리지 않아요.':frame==='1'?'업비트 KRW-BTC · 최근 60분':'')
  :frame==='1'?'1분봉은 봉 하나의 길이예요. 갱신은 공급원 시세와 거래시간을 따르며, 장외에는 멈춰 보일 수 있어요.':'ETF 1초봉은 현재 공급원에서 제공하지 않아요.';
 intervalNote.hidden=!intervalNote.textContent;
 if(code==='BTC'&&frame==='1S'){
  const wrap=document.createElement('div');wrap.className='second-candles';
  secStatus=document.createElement('p');
  secSvg=secNode('svg',{viewBox:'0 0 416 220',role:'img','aria-label':'최근 60초 비트코인 원화 초봉 차트'});
  wrap.append(secStatus,secSvg);chartEl.replaceChildren(wrap);
  secondNeedsHistory=true;renderSeconds();getSecondHistory();
  return;
 }
 if(code==='BTC'&&frame==='1'){
  const wrap=document.createElement('div');wrap.className='second-candles minute-candles';
  minuteStatus=document.createElement('p');minuteOhlc=document.createElement('p');
  minuteSvg=secNode('svg',{viewBox:'0 0 416 220',role:'img','aria-label':'최근 60분 비트코인 원화 1분봉 차트'});
  wrap.append(minuteStatus,minuteOhlc,minuteSvg);chartEl.replaceChildren(wrap);
  minutePaint='';minuteNeedsHistory=true;renderMinutes();refreshMinutes();
  return;
 }
 widget(chartEl,all[code],true,chartPeriods.find(([key])=>key===frame));
}

function detail(code,rebuild=false){
 selected=code;
 const btc=code==='BTC';
 set('detail-title',btc?'비트코인':code);set('detail-kicker',btc?'CRYPTO DETAIL':'US ETF · CHART');
 $('btc-detail').hidden=!btc;
 const detailQuote=$('detail-quote');
 if(detailQuote){
  detailQuote.hidden=btc;detailQuote.replaceChildren();
  if(!btc){
   const ticker=document.createElement('tv-tickers');
   ticker.setAttribute('symbols',all[code]);ticker.setAttribute('direction','horizontal');
   ticker.setAttribute('item-size','compact');ticker.setAttribute('hide-chart','');
   ticker.setAttribute('aria-label',code+' 전일 대비 등락률');
   ticker.addEventListener('tv-link-open',e=>e.preventDefault());detailQuote.append(ticker);
  }
 }
 $('detail-note').hidden=btc;
 set('detail-note',btc?'':'미국 ETF · 지연 시세');
 if(!rebuild&&!$('details').open)$('details').showModal();
 drawDetailChart(code);render();
}
document.querySelectorAll('[data-symbol]').forEach(b=>{
 b.addEventListener('click',()=>detail(b.dataset.symbol));
 b.closest('.card').addEventListener('click',e=>{if(!e.target.closest('a,button,iframe'))detail(b.dataset.symbol)});
});
document.querySelectorAll('[data-close]').forEach(b=>b.addEventListener('click',()=>$(b.dataset.close).close()));
$('details').addEventListener('close',()=>{selected=null;secSvg=null;secStatus=null;minuteSvg=null;minuteStatus=null;minuteOhlc=null;$('detail-chart').replaceChildren()});
$('theme').addEventListener('click',()=>{theme=theme==='dark'?'light':'dark';storage.set('bok-theme',theme);applyTheme();loadedQuotes=false;if(!document.body.classList.contains('launch')){quotes();loadedQuotes=true}if(selected)detail(selected,true)});
let wantWake=false,screenLock=null,wakePending=false;
async function keepAwake(){
 if(!wantWake||document.hidden||screenLock||wakePending)return;
 wakePending=true;
 try{
  if(!navigator.wakeLock)throw new Error('unsupported');
  const lock=await navigator.wakeLock.request('screen');
  if(!wantWake){await lock.release();return}
  screenLock=lock;$('wake').setAttribute('aria-pressed','true');set('screen-state','화면 켜두기 켜짐');
  lock.addEventListener('release',()=>{if(screenLock===lock)screenLock=null;$('wake').setAttribute('aria-pressed','false');set('screen-state',wantWake?'화면 켜두기 일시 해제':'화면 켜두기는 상단 화면 버튼')},{once:true});
 }catch{$('wake').setAttribute('aria-pressed','false');set('screen-state','아이폰 설정에서 자동 잠금: 안 함')}finally{wakePending=false}
}
$('wake').addEventListener('click',async()=>{
 wantWake=!wantWake;if(wantWake)await keepAwake();else{if(screenLock)await screenLock.release();set('screen-state','화면 켜두기는 상단 화면 버튼')}
});
window.addEventListener('beforeinstallprompt',e=>{e.preventDefault();pendingInstall=e});
window.addEventListener('appinstalled',()=>{pendingInstall=null;$('install').classList.add('off');$('home-install').classList.add('off')});
async function installApp(){if(pendingInstall){const p=pendingInstall;pendingInstall=null;try{await p.prompt()}catch{$('install-guide').showModal()}}else $('install-guide').showModal()}
 $('install').addEventListener('click',installApp);$('home-install').addEventListener('click',installApp);
 const isInstalled=()=>window.matchMedia('(display-mode: standalone)').matches||navigator.standalone;
 let loadedQuotes=false;
 $('enter-board').addEventListener('click',()=>{
  document.body.classList.remove('launch');window.scrollTo(0,0);
  const root=document.documentElement;
  if(!document.fullscreenElement&&document.fullscreenEnabled&&root.requestFullscreen){try{root.requestFullscreen({navigationUI:'hide'}).catch(()=>{})}catch{}}
  if(!loadedQuotes){quotes();loadedQuotes=true}
  wantWake=true;keepAwake();resume();$('exit-board').focus({preventScroll:true});
 });
 $('exit-board').addEventListener('click',async()=>{
  if($('details').open)$('details').close();wantWake=false;
  if(screenLock){try{await screenLock.release()}catch{}}
  for(const x of [upCtl,bnCtl]){if(x.retry){clearTimeout(x.retry);x.retry=0}if(x.socket&&x.socket.readyState<2)x.socket.close()}
  document.body.classList.add('launch');
  if(document.fullscreenElement){try{await document.exitFullscreen()}catch{}}
  $('enter-board').focus({preventScroll:true});
 });
if(isInstalled()){$('install').classList.add('off');$('home-install').classList.add('off');}
function resume(){if(!document.hidden&&!document.body.classList.contains('launch')){
 upCtl.stall();bnCtl.stall();upCtl.open();bnCtl.open();fetchFx();
 if(minuteSvg){minuteNeedsHistory=true;renderMinutes();refreshMinutes()}
 if(secSvg){secondNeedsHistory=true;renderSeconds();getSecondHistory()}
 fallback();keepAwake();render();
}}
document.addEventListener('visibilitychange',resume);window.addEventListener('online',resume);window.addEventListener('offline',()=>{renderMinutes();renderSeconds()});
applyTheme();quotes();resume();setInterval(render,1000);
setInterval(()=>{if(!document.hidden){
 if(secSvg){renderSeconds();if(secondNeedsHistory)getSecondHistory()}
 if(minuteSvg){renderMinutes();refreshMinutes()}
}},1000);
setInterval(()=>{if(!document.hidden&&!document.body.classList.contains('launch')){upCtl.stall();bnCtl.stall();upCtl.open();bnCtl.open();fallback();fetchFx()}},15000);
if('serviceWorker' in navigator&&/^https?:$/.test(location.protocol))navigator.serviceWorker.register('./sw.js').catch(()=>{});
