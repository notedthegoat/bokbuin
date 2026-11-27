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
function stream(url,onopen,onmessage,minDelay){
 const x={socket:null,last:0,lastMsg:0,fail:0,retry:0,blocked:0};
 function schedule(){if(!x.retry&&navigator.onLine&&!document.body.classList.contains('launch')){const delay=Math.max(minDelay,Math.min(60000,1500*2**Math.min(x.fail,6)),x.blocked-clock(),minDelay-(clock()-x.last));x.retry=setTimeout(()=>{x.retry=0;open()},delay)}}
 function open(){
  if(!navigator.onLine||document.hidden||x.socket||document.body.classList.contains('launch'))return;
  if(clock()<x.blocked||clock()-x.last<minDelay){schedule();return}
  x.last=clock();
  let sock;try{sock=new WebSocket(url)}catch{x.fail++;schedule();return}
  x.socket=sock;x.lastMsg=0;sock.binaryType='arraybuffer';
  const guard=setTimeout(()=>{if(sock.readyState===0)sock.close()},12000);
  sock.onopen=()=>{clearTimeout(guard);if(onopen)sock.send(onopen)};
  sock.onmessage=ev=>{try{const d=JSON.parse(typeof ev.data==='string'?ev.data:new TextDecoder().decode(ev.data));if(onmessage(d)){x.lastMsg=clock();x.fail=0}}catch{}};
  sock.onerror=()=>{if(sock.readyState<2)sock.close()};
  sock.onclose=()=>{clearTimeout(guard);if(x.socket===sock)x.socket=null;x.fail++;schedule()};
 }
 x.open=open;
 x.stall=()=>{if(x.socket?.readyState===1&&clock()-(x.lastMsg||x.last)>55000)x.socket.close()};
 return x;
}
const upCtl=stream('wss://api.upbit.com/websocket/v1',JSON.stringify([{ticket:'bokbuin-market-board'},{type:'ticker',codes:['KRW-BTC']},{format:'DEFAULT'}]),d=>d.code==='KRW-BTC'&&setSample('up',d.trade_price,d.trade_timestamp||d.timestamp,{pct:Number.isFinite(d.signed_change_rate)?d.signed_change_rate*100:null}),15000);
const bnCtl=stream('wss://data-stream.binance.vision/ws/btcusdt@miniTicker',null,d=>d.s==='BTCUSDT'&&setSample('bn',d.c,d.E),6000);
let lastUpRest=0,lastBnRest=0,upBusy=false,bnBusy=false;
async function fallback(){
 if(document.hidden||!navigator.onLine)return;
 if(!ready(source.up,'up')&&upCtl.fail>0&&!upBusy&&clock()-upCtl.last>12000&&clock()-lastUpRest>=25000){
  lastUpRest=clock();upBusy=true;
  if(!upCtl.socket)upCtl.blocked=Math.max(upCtl.blocked,clock()+12000);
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
function widget(target,symbol,chart=false){
 const root=document.createElement('div');root.className='tradingview-widget-container';
 const inner=document.createElement('div');inner.className='tradingview-widget-container__widget';
 const error=document.createElement('a');error.className='widget-fallback';error.href='https://www.tradingview.com/symbols/'+symbol.replace(':','-')+'/';error.target='_blank';error.rel='noopener noreferrer';error.textContent='TradingView에서 시세 보기';
 inner.append(error);
 const credit=document.createElement('a');credit.className='widget-link';credit.href=error.href;credit.target='_blank';credit.rel=error.rel;credit.textContent='TradingView';
 const script=document.createElement('script');script.type='text/javascript';script.async=true;
 script.src='https://s3.tradingview.com/external-embedding/embed-widget-'+(chart?'symbol-overview':'single-quote')+'.js';
 script.textContent=JSON.stringify(chart?{
  symbols:[[symbol.split(':')[1],symbol+'|1D']],chartOnly:false,width:'100%',height:'100%',
  locale:'kr',colorTheme:theme,autosize:true,isTransparent:false,backgroundColor:theme==='dark'?'#131f18':'#fffef8',widgetFontColor:theme==='dark'?'#f2f6ea':'#18251a',fontColor:theme==='dark'?'#c9d7ce':'#4d6554',gridLineColor:theme==='dark'?'#314334':'#dbe3d7',upColor:theme==='dark'?'#ff8583':'#b9222a',downColor:theme==='dark'?'#86b8ff':'#174eab',headerFontSize:'large',showVolume:true,showMA:false,hideDateRanges:false,
  hideMarketStatus:false,hideSymbolLogo:true,scalePosition:'right',scaleMode:'Normal',fontSize:'11',changeMode:'no-values',chartType:'candlesticks',borderUpColor:theme==='dark'?'#ff8583':'#b9222a',borderDownColor:theme==='dark'?'#86b8ff':'#174eab',wickUpColor:theme==='dark'?'#ff8583':'#b9222a',wickDownColor:theme==='dark'?'#86b8ff':'#174eab',volumeUpColor:theme==='dark'?'#ff858380':'#b9222a80',volumeDownColor:theme==='dark'?'#86b8ff80':'#174eab80',
  dateRanges:['1d|5','5d|15','1m|60','3m|1D','12m|1D'],timeHoursFormat:'24-hours',lineWidth:2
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
 widget($('detail-chart'),all[code],true);render();
}
document.querySelectorAll('[data-symbol]').forEach(b=>{
 b.addEventListener('click',()=>detail(b.dataset.symbol));
 b.closest('.card').addEventListener('click',e=>{if(!e.target.closest('a,button,iframe'))detail(b.dataset.symbol)});
});
document.querySelectorAll('[data-close]').forEach(b=>b.addEventListener('click',()=>$(b.dataset.close).close()));
$('details').addEventListener('close',()=>{selected=null;$('detail-chart').replaceChildren()});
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
function resume(){if(!document.hidden&&!document.body.classList.contains('launch')){upCtl.open();bnCtl.open();upCtl.stall();bnCtl.stall();fetchFx();fallback();keepAwake();render()}}
document.addEventListener('visibilitychange',resume);window.addEventListener('online',resume);
applyTheme();quotes();resume();setInterval(render,1000);
setInterval(()=>{if(!document.hidden&&!document.body.classList.contains('launch')){bnCtl.stall();upCtl.open();bnCtl.open();fallback();fetchFx()}},15000);
if('serviceWorker' in navigator&&/^https?:$/.test(location.protocol))navigator.serviceWorker.register('./sw.js').catch(()=>{});
