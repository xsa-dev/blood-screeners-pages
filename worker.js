'use strict'
// Browser host for the single, worker-owned Blood application.
const sockets=new Map(),encoder=new TextEncoder(),decoder=new TextDecoder()
let wasm,handle,buffer,output,timer
const capacity=4*1024*1024
function write(text,ptr,limit){
 const dest=new Uint8Array(wasm.memory.buffer,ptr,limit)
 const {read,written}=encoder.encodeInto(text,dest)
 if(read!==text.length)throw Error('WASM input exceeds buffer')
 return written
}
function dispatch(op,id=0,text=''){
 if(!handle)return
 const n=Number(wasm.dispatch(handle,buffer,write(op,buffer,32),BigInt(id),buffer+32,write(text,buffer+32,capacity),BigInt(Math.floor(performance.timeOrigin+performance.now())),output,capacity))
 if(!n)return
 const data=JSON.parse(decoder.decode(new Uint8Array(wasm.memory.buffer,output,n)))
 for(const c of data.commands||[])execute(c)
 if(data.view||data.majors)postMessage(data)
}
function execute({id,op,text}){
 const old=sockets.get(id)
 if(op==='fetch'){
  fetch(text,{signal:AbortSignal.timeout(25000)}).then(r=>r.ok?r.text():'').then(body=>dispatch('rest',id,body)).catch(e=>console.warn(e))
 }else if(op==='send'){
  if(old?.readyState===WebSocket.OPEN)old.send(text)
 }else if(op==='close'){
  sockets.delete(id);old?.close()
 }else if(op==='connect'){
  old?.close()
  const ws=new WebSocket(text);sockets.set(id,ws)
  for(const event of ['open','message','close'])ws.addEventListener(event,e=>{
   if(sockets.get(id)!==ws)return
   if(event==='close')sockets.delete(id)
   dispatch(event,id,e.data??'')
  })
 }
}
async function start(){
 async function read(url,kind){
  for(let i=0;i<2;i++){
   try{
    const r=await fetch(url,{signal:AbortSignal.timeout(60000),cache:i?'reload':'default'})
    if(!r.ok)throw Error(`${url}: ${r.status}`)
    return await r[kind]()
   }catch(error){if(i)throw error}
  }
 }
 const [binary,catalog,demo]=await Promise.all([read('./blood.wasm?v=1c2030e1c586511a','arrayBuffer'),read('./contracts.json','text'),read('./demo.json','text').catch(()=>'{}')])
 wasm=(await WebAssembly.instantiate(binary)).instance.exports
 wasm.__wasm_call_ctors?.()
 buffer=wasm.blood_alloc(capacity*2+32,16)>>>0;output=buffer+capacity+32
 handle=wasm.init(buffer,write(catalog,buffer,capacity))
 if(!handle)throw Error('WASM init')
 dispatch('demo',0,demo)
 timer=setInterval(()=>dispatch('tick'),16)
}
self.onmessage=({data:{op,id,text}})=>dispatch(op,id,text)
self.onerror=()=>{clearInterval(timer);postMessage({error:true});self.close()}
start().catch(e=>{console.error(e);self.onerror()})
