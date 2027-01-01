const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const MAX=16; // pilotos por sala
const TIPOS={'index.html':'text/html; charset=utf-8','manifest.json':'application/manifest+json','sw.js':'text/javascript','icono-192.png':'image/png','icono-512.png':'image/png'};
const web=http.createServer((q,r)=>{let f=q.url.split('?')[0].slice(1);if(!Object.hasOwn(TIPOS,f))f='index.html';r.writeHead(200,{'content-type':TIPOS[f]});fs.createReadStream(path.join(__dirname,'public',f)).pipe(r)});
const wss=new WebSocketServer({server:web,maxPayload:512}),salas=new Map();let sig=1;
const MIN=2; // pilotos mínimos para empezar una carrera
const envia=(c,m)=>{if(c.readyState===1&&c.bufferedAmount<65536)c.send(JSON.stringify(m))},todos=(s,m)=>{for(const c of s)envia(c,m)};
function revisa(s){if(s.activa&&![...s].some(c=>c.corre)){s.activa=false;clearTimeout(s.lluvia);clearTimeout(s.limite);todos(s,{t:'fin',res:s.res||[]})}}
wss.on('connection',(ws,req)=>{
 const q=new URL(req.url,'http://x').searchParams,base=(q.get('sala')||'publica').slice(0,20)+'|'+(q.get('pista')||'0').slice(0,1);
 let k=0,nombre;for(;;k++){nombre=base+'#'+k;const x=salas.get(nombre);if(!x||(!x.activa&&x.size<MAX))break}
 if(!salas.has(nombre))salas.set(nombre,new Set());
 const s=salas.get(nombre);
 if(s.size>=MAX){ws.close(4000,'llena');return}
 s.add(ws);ws.id=sig++;ws.vivo=true;envia(ws,{t:'hola',id:ws.id});
 ws.on('pong',()=>ws.vivo=true);ws.on('error',()=>{});
 ws.on('message',b=>{let m;try{m=JSON.parse(b)}catch{return}if(!m)return;
  if(m.t==='salida'&&!s.activa){const p=[...s].filter(c=>c.e);if(p.length<MIN)return;
   s.activa=true;s.llegados=0;s.res=[];for(const c of p)c.corre=true;todos(s,{t:'salida'});
   if(Math.random()<.5)s.lluvia=setTimeout(()=>todos(s,{t:'lluvia'}),15000+Math.random()*30000);
   s.limite=setTimeout(()=>{for(const c of s)c.corre=false;revisa(s)},360000)}
  if(m.t==='box'){ws.e=null;ws.corre=false;revisa(s)}
  if(m.t==='estado'&&[m.x,m.y,m.a,m.p,m.f,m.c].every(Number.isFinite)){ws.e=[ws.id,String(m.n).slice(0,12),m.c,m.x,m.y,m.a,m.p,m.f];
   if(ws.corre&&m.f>0){ws.corre=false;const n=++s.llegados;s.res.push([ws.e[1],ws.e[2],ws.id]);envia(ws,{t:'llegada',puesto:n});revisa(s)}}});
 ws.on('close',()=>{s.delete(ws);revisa(s);if(!s.size)salas.delete(nombre)});
});
setInterval(()=>{for(const s of salas.values())todos(s,{t:'todos',l:[...s].map(c=>c.e).filter(Boolean),activa:!!s.activa,min:MIN})},66);
setInterval(()=>{for(const c of wss.clients){if(!c.vivo){c.terminate();continue}c.vivo=false;c.ping()}},30000);
web.listen(process.env.PORT||3000,()=>console.log('Turbo Pandilla en marcha'));
