'use strict'
let venue,catalog
self.onmessage=({data})=>{
 self.onmessage=null
 venue=data.venue
 catalog=data.catalog
 const symbols=Object.keys(catalog).filter(s=>catalog[s][venue])
 const size={Binance:100,Bybit:100,Bitget:60,Gate:80,Aster:60}[venue]
 if(!size||!symbols.length)return
 for(let i=0;i<symbols.length;i+=size){
  setTimeout(()=>subscribe(symbols.slice(i,i+size)),200*i/size)
 }
 if(snapshots[venue])seed().catch(e=>console.warn(venue,"snapshot:",e.message))
}

const pending=new Map()
let received=0
function update(symbol,part,data){
 if(!catalog[symbol]?.[venue])return false
 let change=pending.get(symbol)
 if(!change){change={s:symbol};pending.set(symbol,change)}
 change[part]=data
 received++
 return true
}
function quote(_,s,b,a,t){
 if(!(+b>0&&+a>=+b&&Number.isFinite(+a))||!Number.isSafeInteger(t))return false
 return update(s,'q',[b,a,t,Date.now()])
}
function rate(_,s,r,next,t){
 if(r==null||r===''||!Number.isFinite(+r)||!Number.isSafeInteger(next)||!Number.isSafeInteger(t)||next<=t)return false
 return update(s,'f',[+r,next,t,Date.now()])
}
setInterval(()=>{
 if(!pending.size)return
 self.postMessage({venue,updates:[...pending.values()],received})
 pending.clear();received=0
},8)
function subscribe(batch){
 const listedOn=name=>venue===name?batch:[]
function feed(venue,url,adapter,part='both'){
 let ws,watch,retry,attempt=0
 function reset(){
  clearInterval(watch);clearTimeout(retry)
  const old=ws;ws=null;old?.close()
  for(const s of batch){
   if(part!=='funding')update(s,'q',null)
   if(part!=='quote')update(s,'f',null)
  }
 }
 function reconnect(){
  reset()
  retry=setTimeout(open,Math.min(30,2**attempt++)*1000)
 }
 function open(){

  let last=performance.now(),pingAt=last
  let socket
  try{socket=ws=new WebSocket(url)}catch{reconnect();return}
  const send=data=>socket.send(typeof data==='string'?data:JSON.stringify(data))
  const handler=adapter(send)
  socket.onopen=()=>{if(ws===socket)handler.subscribe?.()}
  socket.onerror=socket.onclose=()=>{if(ws===socket)reconnect()}
  socket.onmessage=event=>{
   if(ws!==socket||event.data==='pong')return
   let m
   try{m=JSON.parse(event.data)}catch{return}
   if(!m)return
   if(m.error||m.event==='error'||m.success===false)console.warn(venue,JSON.stringify(m).slice(0,200))
   if(handler.update(m)){last=performance.now();attempt=0}
  }
  watch=setInterval(()=>{
   const now=performance.now()
   if(socket.readyState>=2||now-last>30000){reconnect();return}
   if(socket.readyState===1&&now-pingAt>=18000){handler.ping?.();pingAt=now}
  },500)
 }
 open()
}

 function combined(venue,base,types,part){
  const symbols=listedOn(venue)
  if(!symbols.length)return
  const streams=symbols.flatMap(s=>types.map(t=>encodeURIComponent(s.toLowerCase())+'@'+t)).join('/')
  feed(venue,base+'/stream?streams='+streams,()=>({update({data:d}){
   if(d?.e==='bookTicker')return quote(venue,d.s,d.b,d.a,d.E,d.u)
   if(d?.e==='markPriceUpdate')return rate(venue,d.s,d.r,d.T,d.E)
  }}),part)
 }
 combined('Binance','wss://fstream.binance.com/public',['bookTicker'],'quote')
 combined('Binance','wss://fstream.binance.com/market',['markPrice@1s'],'funding')
 combined('Aster','wss://fstream.asterdex.com',['bookTicker','markPrice@1s'],'both')
 if(listedOn('Bybit').length)feed('Bybit','wss://stream.bybit.com/v5/public/linear',send=>{
  const cache=new Map()
  return {
   subscribe:()=>send({op:'subscribe',args:listedOn('Bybit').map(s=>'tickers.'+s)}),
   ping:()=>send({op:'ping'}),
   update(m){
    if(!m.topic?.startsWith('tickers.')||!m.data)return
    const s=m.topic.slice(8),prev=cache.get(s)
    if(m.type!=='snapshot'&&(!prev||m.cs<=prev.seq))return
    const d={...(m.type==='snapshot'?{}:prev),...m.data,seq:m.cs}
    cache.set(s,d)
    rate('Bybit',s,d.fundingRate,+d.nextFundingTime,m.ts)
    return quote('Bybit',s,d.bid1Price,d.ask1Price,m.ts)
   }
  }
 })
 if(listedOn('Bitget').length)feed('Bitget','wss://ws.bitget.com/v2/ws/public',send=>({
  subscribe:()=>send({op:'subscribe',args:listedOn('Bitget').map(instId=>({instType:'USDT-FUTURES',channel:'ticker',instId}))}),
  ping:()=>send('ping'),
  update(m){
   if(m.arg?.channel!=='ticker'||!Array.isArray(m.data))return
   let ok=false
   for(const d of m.data){
    rate('Bitget',d.instId,d.fundingRate,+d.nextFundingTime,+d.ts)
    if(quote('Bitget',d.instId,d.bidPr,d.askPr,+d.ts))ok=true
   }
   return ok
  }
 }))
 if(listedOn('Gate').length)feed('Gate','wss://fx-ws.gateio.ws/v4/ws/usdt',send=>({
  subscribe(){
   const payload=listedOn('Gate').map(s=>catalog[s].Gate)
   for(const channel of ['futures.book_ticker','futures.tickers'])send({time:Math.floor(Date.now()/1000),channel,event:'subscribe',payload})
  },
  ping:()=>send({time:Math.floor(Date.now()/1000),channel:'futures.ping'}),
  update(m){
   if(m.event!=='update')return
   const d=m.result
   if(m.channel==='futures.book_ticker')return quote('Gate',d.s.replace(/_USDT$/,'USDT'),d.b,d.a,d.t,d.u)
   if(m.channel==='futures.tickers'){
    let ok=false
    for(const v of d)if(rate('Gate',v.contract.replace(/_USDT$/,'USDT'),v.funding_rate,v.funding_next_apply*1000,v.t??m.time_ms))ok=true
    return ok
   }
  }
 }))

}
// A quiet market may send no BBO after subscription. Seed the last known price
// without promoting a REST observation to a fresh streaming quote.
const snapshots={Binance:'https://fapi.binance.com/fapi/v1/ticker/bookTicker',
 Aster:'https://fapi.asterdex.com/fapi/v1/ticker/bookTicker',
 Gate:'https://api.gateio.ws/api/v4/futures/usdt/tickers'}
async function seed(){
 const res=await fetch(snapshots[venue],{signal:AbortSignal.timeout(25000)})
 if(!res.ok)throw Error('HTTP '+res.status)
 const updates=[]
 for(const row of await res.json()){
  const s=row.symbol??row.contract?.replace(/_USDT$/,'USDT')
  const b=row.bidPrice??row.highest_bid,a=row.askPrice??row.lowest_ask,t=row.time??row.cur_time
  if(catalog[s]?.[venue]&&+b>0&&+a>=+b&&Number.isSafeInteger(t))updates.push({s,q:[b,a,t,0]})
 }
 self.postMessage({venue,updates,received:0})
}
