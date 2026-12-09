import React, {useEffect,useState} from 'react';
import {createRoot} from 'react-dom/client';
import './style.css';
type Transaction={kafka_topic:string;kafka_partition:number;kafka_offset:number;event_time:string;masked_tin:string;return_code:string;outcome:string};
type Snapshot={stale:boolean;metrics?:Record<string,number|string>;codes?:{return_code:string;occurrences:number}[];transactions?:Transaction[];health?:Record<string,string>;observed_at?:string};
const fmt=(v:unknown)=>typeof v==='number'?v.toLocaleString():String(v??'—');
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
 return <div className="shell"><aside><h2>◉ EFRIS Eye</h2><p>URA · Operational intelligence</p>{['Overview','Live transactions','Error explorer','Pipeline health'].map(p=><button key={p} className={p===page?'active':''} onClick={()=>setPage(p)}>{p}</button>)}<footer>DEV environment</footer></aside><main><header><div><h1>{page}</h1><p>Observed EFRIS invoice responses</p></div><strong className={connected?'success':'danger'}>{connected?'● SSE connected':'○ SSE reconnecting'}</strong></header>
 {(!connected||data.stale)&&<div className="alert" role="status">Source health degraded or unverified. Showing last available data; live CDC is not guaranteed.</div>}
 {page==='Overview'&&<section className="metrics">{[['Recorded attempts',m?.attempts],['Successful',m?.successes],['Failed',m?.failures],['Observed success rate',rate],['Affected TINs',m?.taxpayers],['Unclassified',m?.unknown]].map(([name,value])=><article key={String(name)}><small>{name}</small><strong>{fmt(value)}</strong></article>)}</section>}
 {(page==='Overview'||page==='Error explorer')&&<article><h3>Top failure codes</h3>{data.codes?.map(c=><div className="barrow" key={c.return_code}><span>{c.return_code}</span><div className="track"><i style={{width:(100*c.occurrences/Math.max(1,data.codes?.[0]?.occurrences??1))+'%'}}/></div><b>{fmt(c.occurrences)}</b></div>)??<p>Awaiting data…</p>}</article>}
 {(page==='Overview'||page==='Live transactions')&&<article><div className="toolbar"><h3>Latest captured records</h3><select value={filter} onChange={e=>setFilter(e.target.value)} aria-label="Outcome"><option value="all">All outcomes</option><option value="success">Success</option><option value="failure">Failure</option><option value="unknown">Unknown</option></select><button onClick={()=>setFrozen(frozen?null:[...(data.transactions??[])])}>{frozen?'Resume':'Pause'}</button></div><div className="tablewrap"><table><thead><tr>{['Event time (provisional)','Masked TIN','Return code','Outcome','Offset'].map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>{rows.map(r=><tr key={[r.kafka_topic,r.kafka_partition,r.kafka_offset].join(':')}><td>{r.event_time}</td><td>{r.masked_tin}</td><td>{r.return_code}</td><td className={r.outcome==='success'?'success':r.outcome==='failure'?'danger':''}>{r.outcome}</td><td>{r.kafka_offset}</td></tr>)}</tbody></table></div>{!rows.length&&<p>No matching records available.</p>}<p className="note">Latest 100 records; paused display does not pause ingestion.</p></article>}
 {(page==='Overview'||page==='Pipeline health')&&<article><h3>Pipeline health</h3>{Object.entries(data.health??{}).map(([k,v])=><div className="health" key={k}><span>{k}</span><b className={['RUNNING','available'].includes(v)?'success':v==='unknown'?'':'danger'}>{v}</b></div>)}<p>Last ingestion: {fmt(m?.last_ingested)} (server time)</p><p>Last API observation: {fmt(data.observed_at)}</p></article>}
 <p className="note">DEV POC · Observed rates are not system-wide rates. Event timestamp validation pending.</p></main></div>
}
createRoot(document.getElementById('root')!).render(<App/>);
