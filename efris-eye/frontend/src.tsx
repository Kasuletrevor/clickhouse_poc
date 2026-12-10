import React, {useEffect,useState} from 'react';
import {createRoot} from 'react-dom/client';
import './style.css';
type Transaction={kafka_topic:string;kafka_partition:number;kafka_offset:number;event_time:string;masked_tin:string;return_code:string;outcome:string;tin?:string;device_no?:string;item_description?:string;return_msg?:string;seller_reference_no?:string;currency?:string;gross_amount?:string|null;tax_amount?:string|null};
type Snapshot={stale:boolean;metrics?:Record<string,number|string>;codes?:{return_code:string;occurrences:number}[];transactions?:Transaction[];health?:Record<string,string>;observed_at?:string};
const fmt=(v:unknown)=>typeof v==='number'?v.toLocaleString():String(v??'—');
type Options={internal_details?:boolean;tins?:string[];devices?:string[];codes?:string[];currencies?:string[]};
type Filters={tin:string;device:string;code:string;currency:string;goods:string;outcome:string};
const initialFilters:Filters={tin:'',device:'',code:'',currency:'',goods:'',outcome:'all'};
function LiveMonitor(){
 const [options,setOptions]=useState<Options>({});
 const [draft,setDraft]=useState<Filters>(initialFilters);
 const [applied,setApplied]=useState<Filters>(initialFilters);
 const [records,setRecords]=useState<Transaction[]>([]);
 const [frozen,setFrozen]=useState<Transaction[]|null>(null);
 const [status,setStatus]=useState('Connecting');
 const [expanded,setExpanded]=useState<string|null>(null);
 const [lookupError,setLookupError]=useState(false);
 useEffect(()=>{
  let active=true;
  const refresh=()=>fetch('/api/v1/filters',{cache:'no-store'}).then(r=>{if(!r.ok)throw Error();return r.json()}).then(o=>{if(active){setOptions(o);setLookupError(false)}}).catch(()=>{if(active)setLookupError(true)});
  refresh();const timer=setInterval(refresh,60000);return()=>{active=false;clearInterval(timer)};
 },[]);
 useEffect(()=>{
  setRecords([]);setFrozen(null);setExpanded(null);setStatus('Connecting');
  const params=new URLSearchParams();Object.entries(applied).forEach(([k,v])=>{if(v&&v!=='all')params.set(k,v)});
  const es=new EventSource('/api/v1/live?'+params.toString());
  es.onopen=()=>setStatus('Waiting for records');
  es.onerror=()=>setStatus('Reconnecting');
  es.addEventListener('records',e=>{try{setRecords(JSON.parse(e.data));setStatus('Streaming')}catch{setStatus('Invalid response')}});
  es.addEventListener('unavailable',()=>setStatus('Source unavailable'));
  return()=>es.close();
 },[applied]);
 const change=(key:keyof Filters,value:string)=>setDraft(d=>({...d,[key]:value}));
 const lookup=(key:'tin'|'device',label:string,values:string[]) => <label>{label}<input maxLength={200} list={'eye-'+key} value={draft[key]} onChange={e=>change(key,e.target.value)} placeholder="All" /><datalist id={'eye-'+key}>{values.map(v=><option key={v} value={v}/>)}</datalist></label>;
 const choice=(key:'code'|'currency'|'outcome',label:string,values:string[]) => <label>{label}<select value={draft[key]} onChange={e=>change(key,e.target.value)}><option value={key==='outcome'?'all':''}>All</option>{values.map(v=><option key={v} value={v}>{v}</option>)}</select></label>;
 const rows=frozen??records;
 return <article><div className="toolbar"><h3>Latest captured records</h3><strong className={status==='Streaming'?'success':'danger'}>{status}</strong><button onClick={()=>setFrozen(frozen?null:[...records])}>{frozen?'Resume':'Pause'}</button></div>
 <form className="livefilters" onSubmit={e=>{e.preventDefault();setApplied({...draft})}}>
 {options.internal_details&&lookup('tin','Taxpayer TIN',options.tins??[])}
 {options.internal_details&&lookup('device','Device ID',options.devices??[])}
 {choice('code','Return code',options.codes??[])}
 {choice('currency','Currency',options.currencies??[])}
 {choice('outcome','Outcome',['success','failure','unknown'])}
 {options.internal_details&&<label>Goods / services<input maxLength={200} value={draft.goods} onChange={e=>change('goods',e.target.value)} placeholder="Search description"/></label>}
 <div className="filteractions"><button type="submit">Apply filters</button><button type="button" onClick={()=>{setDraft(initialFilters);setApplied({...initialFilters})}}>Reset</button></div></form>
 {lookupError&&<p className="note">Filter lookup temporarily unavailable.</p>}
 {!options.internal_details&&<p className="note">Restricted details are disabled.</p>}
 <div className="tablewrap"><table className="livetable"><thead><tr>{['Event time (EAT)','TIN',...(options.internal_details?['Device ID','Goods / services']:[]),'Currency','Gross amount','Tax amount','Return code','Outcome',...(options.internal_details?['Response message']:[]),'Offset'].map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>{rows.map(r=>{const key=[r.kafka_topic,r.kafka_partition,r.kafka_offset].join(':');return <React.Fragment key={key}><tr><td><button className="detailtoggle" aria-expanded={expanded===key} onClick={()=>setExpanded(expanded===key?null:key)}>{expanded===key?'−':'+'}</button> {fmt(r.event_time)}</td><td>{r.tin??r.masked_tin}</td>{options.internal_details&&<><td>{fmt(r.device_no)}</td><td className="preview" title={r.item_description}>{fmt(r.item_description)}</td></>}<td>{fmt(r.currency)}</td><td>{fmt(r.gross_amount)}</td><td>{fmt(r.tax_amount)}</td><td>{r.return_code}</td><td className={r.outcome==='success'?'success':r.outcome==='failure'?'danger':''}>{r.outcome}</td>{options.internal_details&&<td className="preview" title={r.return_msg}>{fmt(r.return_msg)}</td>}<td>{r.kafka_offset}</td></tr>{expanded===key&&<tr><td colSpan={options.internal_details?11:8}><div className="eventdetail">{options.internal_details&&<><p><b>Goods / services:</b> {fmt(r.item_description)}</p><p><b>Response:</b> {fmt(r.return_msg)}</p><p><b>Seller reference:</b> {fmt(r.seller_reference_no)}</p></>}<p><b>Kafka:</b> {r.kafka_topic} / {r.kafka_partition} / {r.kafka_offset}</p></div></td></tr>}</React.Fragment>})}</tbody></table></div>
 {!rows.length&&<p>{status==='Streaming'?'No matching records available.':'Awaiting matching records…'}</p>}
 <p className="note">Latest 100 matching captured records, ordered by Kafka offset within partition. Pause freezes display only. Source clock synchronization pending.</p></article>
}
function App(){
 const [data,setData]=useState<Snapshot>({stale:true});
 const [connected,setConnected]=useState(false);
 const [page,setPage]=useState('Overview');
 const [filter,setFilter]=useState('all');
 const [frozen,setFrozen]=useState<Transaction[]|null>(null);
 useEffect(()=>{
  const es=new EventSource('/api/v1/stream');
  es.onopen=()=>setConnected(true);es.onerror=()=>setConnected(false);
  es.addEventListener('snapshot',e=>{try{setData(JSON.parse(e.data))}catch{}});
  return ()=>es.close();
 },[]);
 const m=data.metrics;
 const rows=(frozen??data.transactions??[]).filter(r=>filter==='all'||r.outcome===filter);
 const rate=m&&Number(m.attempts)>0?(100*Number(m.successes)/Number(m.attempts)).toFixed(2)+'%':'—';
 return <div className="shell"><aside><h2>◉ EFRIS Eye</h2><p>URA · Operational intelligence</p>{['Overview','Live transactions','Error explorer','Pipeline health'].map(p=><button key={p} className={p===page?'active':''} onClick={()=>setPage(p)}>{p}</button>)}<footer>TEST environment</footer></aside><main><header><div><h1>{page}</h1><p>Observed EFRIS invoice responses</p></div><strong className={connected?'success':'danger'}>{connected?'● SSE connected':'○ SSE reconnecting'}</strong></header>
 {(!connected||data.stale)&&<div className="alert" role="status">Source health degraded or unverified. Showing last available data; live CDC is not guaranteed.</div>}
 {page==='Overview'&&<section className="metrics">{[['Recorded attempts',m?.attempts],['Successful',m?.successes],['Failed',m?.failures],['Observed success rate',rate],['Affected TINs',m?.taxpayers],['Unclassified',m?.unknown]].map(([name,value])=><article key={String(name)}><small>{name}</small><strong>{fmt(value)}</strong></article>)}</section>}
 {(page==='Overview'||page==='Error explorer')&&<article><h3>Top failure codes</h3>{data.codes?.map(c=><div className="barrow" key={c.return_code}><span>{c.return_code}</span><div className="track"><i style={{width:(100*c.occurrences/Math.max(1,data.codes?.[0]?.occurrences??1))+'%'}}/></div><b>{fmt(c.occurrences)}</b></div>)??<p>Awaiting data…</p>}</article>}
 {page==='Live transactions'&&<LiveMonitor/>}
 {page==='Overview'&&<article><div className="toolbar"><h3>Latest captured records</h3><select value={filter} onChange={e=>setFilter(e.target.value)} aria-label="Outcome"><option value="all">All outcomes</option><option value="success">Success</option><option value="failure">Failure</option><option value="unknown">Unknown</option></select><button onClick={()=>setFrozen(frozen?null:[...(data.transactions??[])])}>{frozen?'Resume':'Pause'}</button></div><div className="tablewrap"><table><thead><tr>{['Event time (provisional)','Masked TIN','Return code','Outcome','Offset'].map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>{rows.map(r=><tr key={[r.kafka_topic,r.kafka_partition,r.kafka_offset].join(':')}><td>{r.event_time}</td><td>{r.masked_tin}</td><td>{r.return_code}</td><td className={r.outcome==='success'?'success':r.outcome==='failure'?'danger':''}>{r.outcome}</td><td>{r.kafka_offset}</td></tr>)}</tbody></table></div>{!rows.length&&<p>No matching records available.</p>}<p className="note">Latest 100 records; paused display does not pause ingestion.</p></article>}
 {(page==='Overview'||page==='Pipeline health')&&<article><h3>Pipeline health</h3>{Object.entries(data.health??{}).map(([k,v])=><div className="health" key={k}><span>{k}</span><b className={['RUNNING','available'].includes(v)?'success':v==='unknown'?'':'danger'}>{v}</b></div>)}<p>Last ingestion: {fmt(m?.last_ingested)} (server time)</p><p>Last API observation: {fmt(data.observed_at)}</p></article>}
 <p className="note">TEST POC · Observed rates are not system-wide rates. Source clock synchronization pending.</p></main></div>
}
createRoot(document.getElementById('root')!).render(<App/>);
