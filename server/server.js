const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');
const rooms = new Map();
const fs=require('node:fs');const boardPath=process.env.LEADERBOARD_FILE||'/tmp/shadow-leaderboard.json';let board=new Map();try{board=new Map(JSON.parse(fs.readFileSync(boardPath,'utf8')))}catch{}
board.delete('adventurer');
function rankings(){return [...board.values()].filter(e=>e.name.trim().toLowerCase()!=='adventurer').sort((a,b)=>b.floor-a.floor||a.name.localeCompare(b.name));}
function record(name,floor){name=String(name||'').trim().slice(0,20);if(!name||name.toLowerCase()==='adventurer'||!Number.isInteger(floor)||floor<1||floor>100000)return;const key=name.toLowerCase(),old=board.get(key);if(!old&&board.size>=10000)return;if(old&&old.floor>=floor)return;board.set(key,{name,floor});try{fs.writeFileSync(boardPath+'.tmp',JSON.stringify([...board]));fs.renameSync(boardPath+'.tmp',boardPath)}catch(e){console.warn('Leaderboard save failed',e.message)}}
const server=http.createServer((req,res)=>{
 const path=req.url.split('?')[0];res.setHeader('Access-Control-Allow-Origin','*');res.setHeader('Access-Control-Allow-Methods','GET, POST, OPTIONS');res.setHeader('Access-Control-Allow-Headers','Content-Type');res.setHeader('Content-Type','application/json');res.setHeader('Cache-Control','no-store');
 if(req.method==='OPTIONS'){res.writeHead(204);return res.end();}
 if(path==='/health'){return res.end(JSON.stringify({ok:true,rooms:rooms.size}));}
 if(path==='/leaderboard'&&req.method==='GET')return res.end(JSON.stringify({entries:rankings()}));
 if(path==='/leaderboard'&&req.method==='POST'){let body='';req.on('data',c=>{body+=c;if(body.length>8192)req.destroy()});req.on('end',()=>{try{const m=JSON.parse(body);record(m.name,m.floor);res.end(JSON.stringify({entries:rankings()}));}catch{res.writeHead(400);res.end('{}');}});return;}
 res.writeHead(404);res.end(JSON.stringify({error:'Not found'}));
});
const wss = new WebSocketServer({server,maxPayload:16384});
const send = (s,m)=>{if(s.readyState===WebSocket.OPEN)s.send(JSON.stringify(m));};
const livingHost=r=>r.battleHost&&[...r.members].some(p=>p.id===r.battleHost)?r.battleHost:[...r.members][0]?.id;
const mandatoryFloor=f=>f%14===0||f%15===0||f%50===0;
const mysteryEligible=f=>f>1&&f%5===0&&!mandatoryFloor(f);
function mysteryTarget(f,delta){const target=Math.max(1,f+delta);if(delta>0)for(let n=f+1;n<=target;n++)if(mandatoryFloor(n))return n;return target;}
const snapshot = r=>{for(const s of r.members)send(s,{type:'room',code:r.code,battle:r.battle||null,chest:r.chest||null,mystery:!!r.mystery,mysteryDoors:r.mystery?r.mystery.map((v,i)=>v===null?null:i).filter(v=>v!==null):[],floor:r.floor||1,rewards:r.rewards||0,host:livingHost(r),players:[...r.members].map(p=>({id:p.id,name:p.name,x:p.x,y:p.y,yaw:p.yaw||0,character:p.character||'reaper',weapon:p.weapon||'sword',active:!!p.active,dead:!!p.dead,attack:p.attack||0,attackKind:p.attackKind||'normal'}))});};
function nextFloor(r,target=r.floor+1){r.floor=target;r.mystery=null;if(r.floor%15===0)for(const p of r.members)p.dead=false;for(const p of r.members)if(p.active)record(p.name,r.floor);r.battle=null;r.battleHost=null;r.chest=null;r.ready=new Set();snapshot(r);}
function partyReady(r,s){r.ready??=new Set();r.ready.add(s.id);const active=[...r.members].filter(p=>p.active&&!p.dead);if(active.length&&active.every(p=>r.ready.has(p.id))&&!r.advancing){r.advancing=true;setTimeout(()=>{r.advancing=false;nextFloor(r);},3200).unref();}}
function leave(s){const r=s.room;if(!r)return;s.room=null;r.members.delete(s);if(!r.members.size){setTimeout(()=>{if(!r.members.size&&rooms.get(r.code)===r)rooms.delete(r.code);},180000).unref();}else snapshot(r);}
wss.on('connection',s=>{
  if(wss.clients.size>200){s.close(1013,'Server full');return;}
  s.id=crypto.randomUUID();s.alive=true;s.on('pong',()=>s.alive=true);
  let windowStart=Date.now(),count=0;
  s.on('error',()=>leave(s));
  s.on('close',()=>leave(s));
  s.on('message',raw=>{
    const now=Date.now();if(now-windowStart>=1000){windowStart=now;count=0;}if(++count>160){s.close(1008,'Rate limit');return;}
    let m;try{m=JSON.parse(raw.toString());}catch{return;}if(!m||typeof m!=='object')return;
    if(m.type==='create'||m.type==='join'){
      let r;
      if(m.type==='create'){if(rooms.size>=100)return send(s,{type:'error',message:'Server full'});let code;do{code=crypto.randomBytes(6).toString('hex').toUpperCase();}while(rooms.has(code));r={code,members:new Set(),floor:1,rewards:0};}
      else {r=rooms.get(String(m.code||'').trim().toUpperCase());if(!r)return send(s,{type:'error',message:'Room expired or unavailable'});
 const token=typeof m.token==='string'&&/^[a-f0-9-]{36}$/i.test(m.token)?m.token:null;
 if(token){for(const p of [...r.members])if(p!==s&&p.token===token){r.members.delete(p);p.room=null;p.close(4001,'Replaced by reconnect');}}
 if(r.members.size>=4&&!r.members.has(s))return send(s,{type:'error',message:'Room is full (4 players)'});}
      if(s.room===r)return snapshot(r);
      leave(s);rooms.set(r.code,r);s.room=r;s.token=typeof m.token==='string'&&/^[a-f0-9-]{36}$/i.test(m.token)?m.token:null;s.name=String(m.name||'Adventurer').slice(0,24);s.x=0;s.y=0;r.members.add(s);record(s.name,1);send(s,{type:'joined',id:s.id,code:r.code});snapshot(r);
    }else if(m.type==='leave'){leave(s);}
    else if(m.type==='battleInit'&&!s.dead&&s.room&&m.floor===s.room.floor&&!s.room.battle&&Array.isArray(m.enemies)&&m.enemies.length<=128){
 const es=m.enemies;if(!es.length||!es.every(e=>e&&Number.isFinite(e.hp)&&e.hp>0&&e.hp<=10000000&&Number.isFinite(e.x)&&Number.isFinite(e.z)))return;
 s.room.battleHost=livingHost(s.room);s.room.battle={floor:s.room.floor,enemies:es.map((e,i)=>({id:i,hp:e.hp,x:e.x,z:e.z})),cleared:false};snapshot(s.room);
 }else if(m.type==='battlePositions'&&s.room?.battle&&livingHost(s.room)===s.id&&Array.isArray(m.enemies)&&m.enemies.length<=128){
 for(const p of m.enemies){if(!p||!Number.isInteger(p.id)||!Number.isFinite(p.x)||!Number.isFinite(p.z))continue;const e=s.room.battle.enemies[p.id];if(e&&e.hp>0){e.x=Math.max(-1000,Math.min(1000,p.x));e.z=Math.max(-1000,Math.min(1000,p.z));}}
 }else if(m.type==='hit'&&!s.dead&&s.room?.battle&&m.floor===s.room.floor&&Number.isInteger(m.id)&&Number.isFinite(m.damage)&&m.damage>0){
 const b=s.room.battle,e=b.enemies[m.id];if(e&&e.hp>0){e.hp=Math.max(0,e.hp-Math.min(100,m.damage));b.cleared=b.enemies.every(e=>e.hp<=0);if(b.cleared){const r=s.room;if(r.floor%14===0||r.floor%50===0){r.chest={x:e.x,z:e.z,at:Date.now()};}else{r.rewards+=5*b.enemies.length;if(mysteryEligible(r.floor)){r.mysteryHistory??=new Map();if(!r.mysteryHistory.has(r.floor)){const forward=1+crypto.randomInt(3),backward=-(1+crypto.randomInt(3));r.mysteryHistory.set(r.floor,crypto.randomInt(2)?[forward,backward]:[backward,forward]);}r.mystery=r.mysteryHistory.get(r.floor);}else setTimeout(()=>{if(r.battle===b)nextFloor(r);},3000).unref();}}snapshot(s.room);}
 }else if(m.type==='mysteryChoice'&&s.room?.mystery&&s.room.battle?.cleared&&m.floor===s.room.floor&&livingHost(s.room)===s.id&&(m.door===0||m.door===1)){const r=s.room,delta=r.mystery[m.door];if(!Number.isInteger(delta))return;if(delta<0)r.mystery[m.door]=null;nextFloor(r,mysteryTarget(r.floor,delta));
 }else if(m.type==='enemyAttack'&&s.room?.battle&&livingHost(s.room)===s.id&&m.floor===s.room.floor&&Number.isInteger(m.id)){
 const r=s.room,e=r.battle.enemies[m.id];if(e&&e.hp>0&&Date.now()-(e.lastAttack||0)>1000){e.lastAttack=Date.now();const p=[...r.members].filter(p=>p.active&&!p.dead).sort((a,b)=>Math.hypot(a.x-e.x,a.y-e.z)-Math.hypot(b.x-e.x,b.y-e.z))[0];if(p&&Math.hypot(p.x-e.x,p.y-e.z)<=Math.max(2.4,Math.min(12,Number(m.range)||2.4)))send(p,{type:'enemyDamage',floor:r.floor,amount:Math.max(1,Math.min(100,Number(m.amount)||10))});}
 }else if(m.type==='claimChest'&&!s.dead&&s.room?.chest&&m.floor===s.room.floor&&Date.now()-s.room.chest.at>=1200&&Math.hypot(s.x-s.room.chest.x,s.y-s.room.chest.z)<2.5){const r=s.room;r.rewards+=r.floor%50===0?300*Math.floor(r.floor/50):20+Math.floor(r.floor/3)*10;nextFloor(r);}
 else if(m.type==='sanctuaryReady'&&!s.dead&&s.room&&m.floor===s.room.floor&&s.room.floor%15===0&&Math.hypot(s.x,s.y)<3.5){partyReady(s.room,s);}
 else if(m.type==='attackEvent'&&!s.dead&&s.room&&Number.isSafeInteger(m.seq)&&m.seq>0&&['normal','special','character'].includes(m.kind)){s.attack=m.seq;s.attackKind=m.kind;for(const p of s.room.members)if(p!==s)send(p,{type:'attackEvent',id:s.id,seq:m.seq,kind:m.kind});}
 else if(m.type==='visual'&&!s.dead&&s.room&&m.floor===s.room.floor&&['projectile','ring','ability'].includes(m.kind)&&[m.x,m.y,m.z,m.yaw].every(Number.isFinite)){const v={type:'visual',kind:m.kind,floor:m.floor,x:m.x,y:m.y,z:m.z,yaw:m.yaw,weapon:['bow','staff','sword','axe'].includes(m.weapon)?m.weapon:'sword',speed:Math.max(0,Math.min(25,Number(m.speed)||0)),life:Math.max(.1,Math.min(3,Number(m.life)||.5)),radius:Math.max(.2,Math.min(6,Number(m.radius)||1)),color:Number.isInteger(m.color)?m.color&0xffffff:0x79dcff};for(const p of s.room.members)if(p!==s)send(p,v);}
else if(m.type==='move'&&s.room&&Number.isFinite(m.x)&&Number.isFinite(m.y)){s.x=Math.max(-1000,Math.min(1000,m.x));s.y=Math.max(-1000,Math.min(1000,m.y));s.yaw=Number.isFinite(m.yaw)?m.yaw:0;s.character=String(m.character||'reaper').slice(0,24);s.weapon=String(m.weapon||'sword').slice(0,24);s.active=!!m.active;if(Number.isSafeInteger(m.attack)&&m.attack>=0){s.attack=m.attack;s.attackKind=['normal','special','character'].includes(m.attackKind)?m.attackKind:'normal';}}
  });
});
setInterval(()=>{for(const r of rooms.values())snapshot(r);},100).unref();
setInterval(()=>{for(const s of wss.clients){if(!s.alive){s.missed=(s.missed||0)+1;if(s.missed>=4){s.terminate();continue;}}else s.missed=0;s.alive=false;s.ping();}},30000).unref();
server.listen(Number(process.env.PORT)||8080,'0.0.0.0');
