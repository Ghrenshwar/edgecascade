'use strict';
const $=id=>document.getElementById(id), format=n=>Number(n).toLocaleString();
const desc={burst:['Cache stampede','Run 500 concurrent requests through the CDN.'],cache:['Scan pollution','Compare two actual admission policies on the same synthetic trace.'],failover:['Origin outage','Simulate a failed primary backend and measure fallback.'],purge:['Tag invalidation','Warm, invalidate, and refetch a cached item.']};
let selected='burst',busy=false;
document.querySelectorAll('.exp').forEach(button=>button.addEventListener('click',()=>{if(busy)return;selected=button.dataset.scenario;document.querySelectorAll('.exp').forEach(b=>{b.classList.toggle('active',b===button);b.setAttribute('aria-pressed',String(b===button))});$('scenario-name').textContent=desc[selected][0];$('scenario-help').textContent=desc[selected][1]}));
const val=(id,value)=>$(id).textContent=value;
function bar(tier,stat){const p=stat.requests?Math.round(100*stat.hits/stat.requests):0;$(tier+'-bar').style.width=p+'%';val(tier+'-label',stat.requests?format(stat.hits)+' / '+format(stat.requests)+' ('+p+'%)':'0 / 0')}
async function run(){
 if(busy)return;busy=true;$('run').disabled=true;document.querySelector('.network').classList.add('running');val('status','RUNNING...');val('description','Executing the selected Go workload…');
 try{
  const response=await fetch('/api/run?scenario='+encodeURIComponent(selected),{headers:{Accept:'application/json'},cache:'no-store'});if(!response.ok)throw new Error('Server returned '+response.status);
  const d=await response.json();val('description',d.description);val('requests',format(d.requests));val('status','COMPLETED');
  if(selected==='cache'){val('label-origin','WINDOW + FREQ HITS');val('origin-fetches',format(d.cacheHits));val('detail-origin','Capacity 32');val('label-third','LRU HITS');val('third',format(d.lruHits));val('detail-third','Same request sequence');val('label-fourth','HIT RATE Δ');val('fourth',((d.cacheHits-d.lruHits)/d.requests*100).toFixed(1)+' pp');val('detail-fourth','Synthetic workload only')}
  else{val('label-origin','ORIGIN FETCHES');val('origin-fetches',format(d.originFetches));val('detail-origin','Fetched from origin');val('label-third','COALESCED');val('third',format(d.edge.coalesced+d.shield.coalesced));val('detail-third','Duplicate requests merged');val('label-fourth','P95 LATENCY');val('fourth',Number(d.p95Ms).toFixed(2));val('detail-fourth','Milliseconds, runtime only')}
  bar('edge',d.edge);bar('shield',d.shield);val('failover',format(d.failovers));$('events').replaceChildren(...d.events.map(e=>{const li=document.createElement('li');li.textContent=e;return li}));val('raw',JSON.stringify(d,null,2));
 }catch(e){val('description','Experiment failed: '+e.message+'. Try again.');val('status','ERROR');['requests','origin-fetches','third','fourth','edge-label','shield-label','failover'].forEach(id=>val(id,'—'));val('raw','{}');$('edge-bar').style.width='0%';$('shield-bar').style.width='0%';$('events').replaceChildren(document.createTextNode('No result received.'))}
 finally{busy=false;$('run').disabled=false;document.querySelector('.network').classList.remove('running')}
}
$('run').addEventListener('click',run);fetch('/health',{cache:'no-store'}).then(r=>{if(!r.ok)throw Error();return r.json()}).then(d=>{$('health').lastChild.textContent=' API '+d.status.toUpperCase()}).catch(()=>{$('health').lastChild.textContent=' API UNAVAILABLE';$('health').querySelector('i').style.background='#ff7777'});
document.querySelectorAll('.exp').forEach(b=>b.setAttribute('aria-pressed',String(b.classList.contains('active'))));
