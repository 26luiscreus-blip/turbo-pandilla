const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const MAX=16; // pilotos por sala
const crypto=require('crypto'),{UPSTASH_REDIS_REST_URL:URLDB,UPSTASH_REDIS_REST_TOKEN:TOK}=process.env,mem=new Map(),SECRETO=TOK||crypto.randomBytes(32).toString('hex');
async function redis(...cmd){if(!URLDB){if(cmd[0]==='SET')mem.set(cmd[1],cmd[2]);return mem.get(cmd[1])??null}const j=await(await fetch(URLDB,{method:'POST',headers:{authorization:'Bearer '+TOK},body:JSON.stringify(cmd)})).json();if(j.error)throw Error(j.error);return j.result}
const lee=async k=>JSON.parse(await redis('GET',k)),pone=(k,o)=>redis('SET',k,JSON.stringify(o));
const firma=u=>crypto.createHmac('sha256',SECRETO).update(u).digest('hex'),quien=t=>{const[u,f]=String(t).split('.');return u&&f===firma(u)?u:null},intentos=new Map();setInterval(()=>intentos.clear(),60000);
async function api(q,r){const di=(o,c=200)=>{r.writeHead(c,{'content-type':'application/json'});r.end(JSON.stringify(o))};
 try{const url=new URL(q.url,'http://x');
  if(url.pathname==='/api/ranking')return di({...(await lee('tp:rank:'+(+url.searchParams.get('pista')|0))||{v:{},c:{}}),fijo:!!URLDB});
  let t='';for await(const d of q){t+=d;if(t.length>4000)return di({error:'Demasiado grande'},413)}const m=JSON.parse(t);
  if(url.pathname==='/api/entrar'){const ip=String(q.headers['x-forwarded-for']||q.socket.remoteAddress).split(',').pop(),n=(intentos.get(ip)||0)+1;intentos.set(ip,n);if(n>10)return di({error:'Espera un minuto'},429);
   const u=String(m.u).toLowerCase(),p=String(m.p);if(!/^[a-z0-9_ñ]{3,12}$/.test(u)||p.length<6)return di({error:'Apodo de 3 a 12 letras y contraseña de 6 o más'},400);
   let c=await lee('tp:u:'+u);const hash=sal=>crypto.scryptSync(p,sal,32).toString('hex');
   if(!c){const sal=crypto.randomBytes(16).toString('hex');c={sal,hash:hash(sal),datos:null};await pone('tp:u:'+u,c)}else if(hash(c.sal)!==c.hash)return di({error:'Contraseña incorrecta'},403);
   return di({token:u+'.'+firma(u),u,datos:c.datos})}
  const u=quien(m.token),c=u&&await lee('tp:u:'+u);if(!c)return di({error:'Inicia sesión otra vez'},403);c.datos=m.datos;await pone('tp:u:'+u,c);di({ok:true})
 }catch(e){console.error(e.message);di({error:'Error del servidor'},500)}}
async function marca(pista,k,u,t){try{const key='tp:rank:'+pista,r=await lee(key)||{v:{},c:{}};if(!r[k][u]||t<r[k][u]){r[k][u]=t;r[k]=Object.fromEntries(Object.entries(r[k]).sort((a,b)=>a[1]-b[1]).slice(0,10));await pone(key,r)}}catch(e){console.error(e.message)}}
const TIPOS={'index.html':'text/html; charset=utf-8','manifest.json':'application/manifest+json','sw.js':'text/javascript','icono-192.png':'image/png','icono-512.png':'image/png'};
const web=http.createServer((q,r)=>{if(q.url.startsWith('/api/'))return api(q,r);let f=q.url.split('?')[0].slice(1);if(!Object.hasOwn(TIPOS,f))f='index.html';r.writeHead(200,{'content-type':TIPOS[f]});fs.createReadStream(path.join(__dirname,'public',f)).pipe(r)});
const wss=new WebSocketServer({server:web,maxPayload:16384}),salas=new Map();let sig=1;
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
  if(m.t==='yo')ws.u=quien(m.token);
  if(m.t==='voz'){ws.voz=true;envia(ws,{t:'voces',ids:[...s].filter(c=>c!==ws&&c.voz).map(c=>c.id)})}
  if(m.t==='senal')for(const c of s)if(c.id===m.para&&c.voz)envia(c,{t:'senal',de:ws.id,d:m.d});
  if(m.t==='vuelta'&&ws.corre&&ws.u&&m.v>10&&m.v<600)marca(+base.split('|')[1]|0,'v',ws.u,+m.v.toFixed(1));
  if(m.t==='salida'&&!s.activa){const p=[...s].filter(c=>c.e);if(p.length<MIN)return;
   s.activa=true;s.llegados=0;s.res=[];s.inicio=Date.now()+4000;for(const c of p)c.corre=true;todos(s,{t:'salida'});
   if(Math.random()<.5)s.lluvia=setTimeout(()=>todos(s,{t:'lluvia'}),15000+Math.random()*30000);
   s.limite=setTimeout(()=>{for(const c of s)c.corre=false;revisa(s)},360000)}
  if(m.t==='box'){ws.e=null;ws.corre=false;revisa(s)}
  if(m.t==='estado'&&[m.x,m.y,m.a,m.p,m.f,m.c].every(Number.isFinite)){ws.e=[ws.id,String(m.n).slice(0,12),m.c,m.x,m.y,m.a,m.p,m.f];
   if(ws.corre&&m.f>0){ws.corre=false;const n=++s.llegados;const tm=+((Date.now()-s.inicio)/1000).toFixed(1);s.res.push([ws.e[1],ws.e[2],ws.id,tm]);if(n===1)todos(s,{t:'primero',n:ws.e[1],tm});if(ws.u&&tm>20)marca(+base.split('|')[1]|0,'c',ws.u,tm);envia(ws,{t:'llegada',puesto:n});revisa(s)}}});
 ws.on('close',()=>{s.delete(ws);revisa(s);if(!s.size)salas.delete(nombre)});
});
setInterval(()=>{for(const s of salas.values())todos(s,{t:'todos',l:[...s].map(c=>c.e).filter(Boolean),activa:!!s.activa,min:MIN})},66);
setInterval(()=>{for(const c of wss.clients){if(!c.vivo){c.terminate();continue}c.vivo=false;c.ping()}},30000);
web.listen(process.env.PORT||3000,()=>console.log('Turbo Pandilla en marcha'));
