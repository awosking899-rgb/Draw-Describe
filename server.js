const express=require('express');
const http=require('http');
const {Server}=require('socket.io');
const crypto=require('crypto');
const app=express(); app.use(express.static('public'));
const server=http.createServer(app); const io=new Server(server);
const rooms=new Map(); const MAX=6;
const prompts=[
 {name:'قطة',hint:'حيوان منزلي',emoji:'🐈'},{name:'مظلة',hint:'تستخدم عند المطر',emoji:'☂️'},
 {name:'بيت',hint:'مكان للسكن',emoji:'🏠'},{name:'شجرة',hint:'نبات طويل',emoji:'🌳'},
 {name:'سيارة',hint:'وسيلة نقل',emoji:'🚗'},{name:'قمر',hint:'يظهر في الليل',emoji:'🌙'},
 {name:'بيتزا',hint:'وجبة دائرية',emoji:'🍕'},{name:'سمكة',hint:'تعيش في الماء',emoji:'🐟'},
 {name:'طائرة',hint:'تطير في السماء',emoji:'✈️'},{name:'ساعة',hint:'تقيس الوقت',emoji:'⌚'},
 {name:'كرة',hint:'لعبة رياضية',emoji:'⚽'},{name:'زهرة',hint:'نبات جميل',emoji:'🌷'},
 {name:'جبل',hint:'مرتفع طبيعي',emoji:'⛰️'},{name:'كتاب',hint:'تقرأه',emoji:'📚'},
 {name:'آيس كريم',hint:'حلوى باردة',emoji:'🍦'},{name:'سفينة',hint:'تبحر',emoji:'🚢'},
 {name:'مفتاح',hint:'يفتح الأقفال',emoji:'🔑'},{name:'روبوت',hint:'آلة ذكية',emoji:'🤖'},
 {name:'فراشة',hint:'حشرة ملونة',emoji:'🦋'},{name:'موز',hint:'فاكهة صفراء',emoji:'🍌'},
 {name:'صاروخ',hint:'ينطلق إلى الفضاء',emoji:'🚀'},{name:'نظارة',hint:'تساعد على الرؤية',emoji:'👓'},
 {name:'كرسي',hint:'تجلس عليه',emoji:'🪑'},{name:'قلعة',hint:'بناء دفاعي',emoji:'🏰'}
];
function pub(room){return {code:room.code,hostId:room.hostId,players:room.players.map(p=>({id:p.id,name:p.name,avatar:p.avatar,connected:p.connected,mic:p.mic,speaking:p.speaking})),phase:room.phase,round:room.round,roundDuration:room.duration,endsAt:room.endsAt,descriptorId:room.descriptorId,results:room.results,roundOrder:room.order};}
function emitRoom(r){io.to(r.code).emit('room:update',pub(r));}
function pick(r){let p=r.players.filter(x=>x.connected);if(!p.length)return null;return p[(r.round)%p.length];}
function endRound(r){if(r.phase!=='playing')return; clearTimeout(r.timer);r.phase='results';r.endsAt=null;r.results={secret:r.secret,drawings:r.drawings||{}};emitRoom(r);}
function startRound(r){
 if(r.players.filter(p=>p.connected).length<2)return;
 clearTimeout(r.timer); r.round++;r.phase='playing';r.drawings={};r.results=null;
 const d=pick(r); if(!d){r.phase='waiting';return;} r.descriptorId=d.id;
 let candidates=prompts.filter(x=>x.name!==r.lastSecret);r.secret=candidates[Math.floor(Math.random()*candidates.length)];r.lastSecret=r.secret.name;
 r.endsAt=Date.now()+r.duration*1000; emitRoom(r);
 io.to(d.id).emit('secret:prompt',r.secret);
 r.timer=setTimeout(()=>endRound(r),r.duration*1000);
}
io.on('connection',s=>{
 s.on('room:create',({name})=>{
  let code;do{code=crypto.randomBytes(3).toString('hex').toUpperCase()}while(rooms.has(code));
  let r={code,hostId:s.id,players:[],phase:'waiting',round:0,duration:90,endsAt:null,descriptorId:null,results:null,order:[],secret:null,drawings:{},lastSecret:null,timer:null};
  rooms.set(code,r);joinRoom(s,r,name);s.emit('room:created',{code});
 });
 s.on('room:join',({code,name})=>{const r=rooms.get(String(code||'').toUpperCase());if(!r)return s.emit('error:message','رمز الغرفة غير صحيح');if(r.players.some(p=>p.id===s.id))return;if(r.players.length>=MAX)return s.emit('error:message','الغرفة ممتلئة (6 لاعبين)');if(r.phase!=='waiting'&&r.phase!=='results')return s.emit('error:message','اللعبة جارية حالياً');joinRoom(s,r,name);});
 function joinRoom(sock,r,name){name=String(name||'لاعب').trim().slice(0,20)||'لاعب';r.players.push({id:sock.id,name,avatar:['🦊','🐼','🐸','🐧','🐱','🐻'][r.players.length%6],connected:true,mic:false,speaking:false});sock.join(r.code);emitRoom(r);}
 s.on('room:start',({duration})=>{let r=rooms.get(s.data.code);if(!r||r.hostId!==s.id)return;if(r.players.filter(p=>p.connected).length<2)return s.emit('error:message','تحتاج الغرفة إلى لاعبين على الأقل');r.duration=Math.max(30,Math.min(180,Number(duration)||90));r.round=0;r.order=r.players.map(p=>p.id);startRound(r);});
 s.on('round:end',()=>{let r=rooms.get(s.data.code);if(r&&r.hostId===s.id)endRound(r);});
 s.on('drawing:submit',data=>{let r=rooms.get(s.data.code);if(!r||r.phase!=='playing'||s.id===r.descriptorId)return;if(!data||typeof data.image!=='string'||data.image.length>2e6)return;r.drawings[s.id]=data.image;});
 s.on('round:next',()=>{let r=rooms.get(s.data.code);if(!r||r.hostId!==s.id||r.phase!=='results')return;startRound(r);});
 s.on('player:mic',val=>{let r=rooms.get(s.data.code);if(!r)return;let p=r.players.find(x=>x.id===s.id);if(p)p.mic=!!val;emitRoom(r);});
 s.on('player:speaking',val=>{let r=rooms.get(s.data.code);if(!r)return;let p=r.players.find(x=>x.id===s.id);if(p)p.speaking=!!val;emitRoom(r);});
 s.on('rtc:signal',({to,signal})=>{if(typeof to==='string'&&signal)io.to(to).emit('rtc:signal',{from:s.id,signal});});
 s.on('disconnect',()=>{for(const r of rooms.values()){let p=r.players.find(x=>x.id===s.id);if(!p)continue;p.connected=false;p.mic=false;p.speaking=false;if(r.hostId===s.id){let next=r.players.find(x=>x.connected);if(next)r.hostId=next.id;}if(r.phase==='playing'&&r.descriptorId===s.id)endRound(r);emitRoom(r);setTimeout(()=>{if(!p.connected){r.players=r.players.filter(x=>x.id!==s.id);if(!r.players.length){clearTimeout(r.timer);rooms.delete(r.code);}else emitRoom(r);}},60000);}});
});
function getRoomFor(s){for(const r of rooms.values())if(r.players.some(p=>p.id===s.id))return r;return null;}
io.on('connection',s=>{s.data.code=null;});
const origJoin=io; // room code stored by lookup
io.on('connection',s=>{s.onAny((event)=>{if(event.startsWith('room:')||event.startsWith('round:')||event.startsWith('drawing:')||event.startsWith('player:')){let r=getRoomFor(s);if(r)s.data.code=r.code;}});});
server.listen(process.env.PORT||3000,()=>console.log('Draw & Describe listening'));
