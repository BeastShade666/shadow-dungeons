const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');
const rooms = new Map();
const server = http.createServer((req,res)=>{
  res.writeHead(req.url === '/health' ? 200 : 404, {'Content-Type':'application/json'});
  res.end(JSON.stringify(req.url === '/health' ? {ok:true,rooms:rooms.size} : {error:'Not found'}));
});
const wss = new WebSocketServer({server,maxPayload:2048});
const send = (s,m)=>{if(s.readyState===WebSocket.OPEN)s.send(JSON.stringify(m));};
const snapshot = r=>{for(const s of r.members)send(s,{type:'room',code:r.code,players:[...r.members].map(p=>({id:p.id,name:p.name,x:p.x,y:p.y}))});};
function leave(s){const r=s.room;if(!r)return;s.room=null;r.members.delete(s);if(!r.members.size)rooms.delete(r.code);else snapshot(r);}
wss.on('connection',s=>{
  if(wss.clients.size>200){s.close(1013,'Server full');return;}
  s.id=crypto.randomUUID();s.alive=true;s.on('pong',()=>s.alive=true);
  let windowStart=Date.now(),count=0;
  s.on('error',()=>leave(s));
  s.on('close',()=>leave(s));
  s.on('message',raw=>{
    const now=Date.now();if(now-windowStart>=1000){windowStart=now;count=0;}if(++count>40){s.close(1008,'Rate limit');return;}
    let m;try{m=JSON.parse(raw.toString());}catch{return;}if(!m||typeof m!=='object')return;
    if(m.type==='create'||m.type==='join'){
      let r;
      if(m.type==='create'){if(rooms.size>=100)return send(s,{type:'error',message:'Server full'});let code;do{code=crypto.randomBytes(6).toString('hex').toUpperCase();}while(rooms.has(code));r={code,members:new Set()};}
      else {r=rooms.get(String(m.code||'').trim().toUpperCase());if(!r||r.members.size>=4&&!r.members.has(s))return send(s,{type:'error',message:'Room unavailable or full'});}
      if(s.room===r)return snapshot(r);
      leave(s);rooms.set(r.code,r);s.room=r;s.name=String(m.name||'Adventurer').slice(0,24);s.x=0;s.y=0;r.members.add(s);send(s,{type:'joined',id:s.id,code:r.code});snapshot(r);
    }else if(m.type==='leave'){leave(s);}
    else if(m.type==='move'&&s.room&&Number.isFinite(m.x)&&Number.isFinite(m.y)){s.x=Math.max(-1000,Math.min(1000,m.x));s.y=Math.max(-1000,Math.min(1000,m.y));}
  });
});
setInterval(()=>{for(const r of rooms.values())snapshot(r);},100).unref();
setInterval(()=>{for(const s of wss.clients){if(!s.alive){s.terminate();continue;}s.alive=false;s.ping();}},30000).unref();
server.listen(Number(process.env.PORT)||8080,'0.0.0.0');
