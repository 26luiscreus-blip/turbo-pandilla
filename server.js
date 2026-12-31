const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const MAX=16; // pilotos por sala
const TIPOS={'index.html':'text/html; charset=utf-8','manifest.json':'application/manifest+json','sw.js':'text/javascript','icono-192.png':'image/png','icono-512.png':'image/png'};
const web=http.createServer((q,r)=>{let f=q.url.split('?')[0].slice(1);if(!Object.hasOwn(TIPOS,f))f='index.html';r.writeHead(200,{'content-type':TIPOS[f]});fs.createReadStream(path.join(__dirname,'public',f)).pipe(r)});
const wss=new WebSocketServer({server:web,maxPayload:512}),salas=new Map();let sig=1;
const envia=(s,m)=>{const t=JSON.stringify(m);for(const c of s)if(c.readyState===1&&c.bufferedAmount<65536)c.send(t)};
wss.on('connection',(ws,req)=>{
 const nombre=(new URL(req.url,'http://x').searchParams.get('sala')||'publica').slice(0,20);
 if(!salas.has(nombre))salas.set(nombre,new Set());
 const s=salas.get(nombre);
 if(s.size>=MAX){ws.close(4000,'llena');return}
 s.add(ws);ws.id=sig++;ws.vivo=true;ws.send(JSON.stringify({t:'hola',id:ws.id}));
 ws.on('pong',()=>ws.vivo=true);ws.on('error',()=>{});
 ws.on('message',b=>{let m;try{m=JSON.parse(b)}catch{return}if(!m)return;
  if(m.t==='salida'&&Date.now()-(s.salida||0)>6000){s.salida=Date.now();envia(s,{t:'salida'})}
  if(m.t==='estado'&&[m.x,m.y,m.a,m.p,m.f,m.c].every(Number.isFinite))ws.e=[ws.id,String(m.n).slice(0,12),m.c,m.x,m.y,m.a,m.p,m.f]});
 ws.on('close',()=>{s.delete(ws);if(!s.size)salas.delete(nombre)});
});
setInterval(()=>{for(const s of salas.values())envia(s,{t:'todos',l:[...s].map(c=>c.e).filter(Boolean)})},66);
setInterval(()=>{for(const c of wss.clients){if(!c.vivo){c.terminate();continue}c.vivo=false;c.ping()}},30000);
web.listen(process.env.PORT||3000,()=>console.log('Turbo Pandilla en marcha'));
