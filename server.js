const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const ROOT = __dirname;
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(ROOT, "data"));
const DB_FILE = path.join(DATA_DIR, "db.json");
const FILE_DIR = path.join(DATA_DIR, "private_files");
const PORT = Number(process.env.PORT) || 4000;
const HOST = process.env.HOST || "0.0.0.0";
const PRICE = 500;
const APP_VERSION = "34.0.0";
const SECRET = process.env.JWT_SECRET || "";
const DEFAULT_PHONE = process.env.VODAFONE_CASH_NUMBER || "01009849672";
const PAYMOB_BASE = (process.env.PAYMOB_BASE_URL || "https://accept.paymob.com").replace(/\/$/, "");
const APP_BASE_URL = String(process.env.APP_BASE_URL || "").replace(/\/+$/, "");
const PAYMOB_ENABLED = !!(APP_BASE_URL && /^https:\/\//i.test(APP_BASE_URL) && process.env.PAYMOB_SECRET_KEY && process.env.PAYMOB_PUBLIC_KEY && /^[1-9]\d*$/.test(process.env.PAYMOB_INTEGRATION_ID || "") && process.env.PAYMOB_HMAC_SECRET);
const WA_ENABLED = !!(process.env.WHATSAPP_TOKEN && process.env.WHATSAPP_PHONE_NUMBER_ID && process.env.WHATSAPP_TEMPLATE_NAME);
const SMS_ENABLED = !!(process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN && process.env.TWILIO_FROM_NUMBER);
const MAX_FILE = 100 * 1024 * 1024;
const MAX_RECEIPT = 8 * 1024 * 1024;
const MIME = {
  ".html":"text/html; charset=utf-8",".css":"text/css; charset=utf-8",".js":"text/javascript; charset=utf-8",
  ".json":"application/json; charset=utf-8",".png":"image/png",".jpg":"image/jpeg",".jpeg":"image/jpeg",
  ".gif":"image/gif",".webp":"image/webp",".pdf":"application/pdf",".zip":"application/zip",
  ".mp3":"audio/mpeg",".mp4":"video/mp4",".wav":"audio/wav",".m4a":"audio/mp4",".txt":"text/plain; charset=utf-8",
  ".doc":"application/msword",".docx":"application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  ".xls":"application/vnd.ms-excel",".xlsx":"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  ".ppt":"application/vnd.ms-powerpoint",".pptx":"application/vnd.openxmlformats-officedocument.presentationml.presentation"
};
fs.mkdirSync(DATA_DIR, {recursive:true});
fs.mkdirSync(FILE_DIR, {recursive:true});

const uid = () => crypto.randomUUID();
const now = () => new Date().toISOString();
const clean = (v, max=180) => String(v ?? "").replace(/[<>]/g,"").trim().slice(0,max);
const num = (v, fallback=0) => Number.isFinite(Number(v)) ? Number(v) : fallback;
const phoneOK = v => /^01[0125]\d{8}$/.test(String(v || ""));
const sha = s => crypto.createHash("sha256").update(String(s)).digest("hex");
const safeEqual = (a,b) => {
  const x=Buffer.from(String(a)), y=Buffer.from(String(b));
  return x.length===y.length && crypto.timingSafeEqual(x,y);
};
function initialState() {
  let old={};
  try { old=JSON.parse(fs.readFileSync(path.join(ROOT,"manifest_and_reconciliation.json"),"utf8")); } catch {}
  const partners=(old.partner_shares||[]).map(x=>({name:clean(x.role),share:num(x.share_percent)}));
  return {
    version:2, settings:{vodafoneCash:DEFAULT_PHONE,price:PRICE,fxRate:num(process.env.FX_RATE_USD_TO_EGP,num(old.fx_rate_usd_to_egp,50.5)),dsrUsd:Math.abs(num(old.totals?.dsr_discrepancy_usd))},
    releases:(old.releases||[]).map(r=>({id:uid(),title:clean(r.title),description:"",streams:num(r.streams),matchedUsd:num(r.matched_usd),fileName:"",filePath:"",downloads:0,createdAt:now()})),
    partners:partners.length?partners:[{name:"كهربا مصر (إدارة وإنتاج)",share:55},{name:"ملحن وموزع موسيقي",share:25},{name:"كاتب الكلمات والأداء",share:20}],
    orders:[],expenses:[],audit:[],paymobEvents:[],stats:{}
  };
}
function loadState() {
  if (!fs.existsSync(DB_FILE)) return initialState();
  try {
    const d=JSON.parse(fs.readFileSync(DB_FILE,"utf8"));
    const base=initialState();
    d.settings={...base.settings,...(d.settings||{})};
    d.releases=Array.isArray(d.releases)?d.releases:base.releases;
    d.partners=Array.isArray(d.partners)?d.partners:base.partners;
    d.orders=Array.isArray(d.orders)?d.orders:[];
    d.expenses=Array.isArray(d.expenses)?d.expenses:[];
    d.audit=Array.isArray(d.audit)?d.audit:[];
    d.paymobEvents=Array.isArray(d.paymobEvents)?d.paymobEvents:[];
    // Recover a previous empty starter database by importing manifest records once.
    if (!d.releases.length && base.releases.length && !d.migratedManifest) {
      d.releases=base.releases; d.migratedManifest=true;
    }
    d.version=2;
    return d;
  } catch (e) { throw new Error("قاعدة البيانات غير قابلة للقراءة: "+e.message); }
}
let state=loadState();
let pgPool=null;
let pgLockClient=null;
let pgWriteQueue=Promise.resolve();
let pgLastError=null;
function save() {
  const snapshot=JSON.stringify(state);
  const tmp=DB_FILE+".tmp";
  fs.writeFileSync(tmp,JSON.stringify(state,null,2),{mode:0o600});
  fs.renameSync(tmp,DB_FILE);
  if(pgPool) {
    // Serialize complete-state snapshots so an older write can never overtake a newer one.
    pgWriteQueue=pgWriteQueue.then(()=>pgPool.query(
      `INSERT INTO km_app_state(state_key,payload) VALUES ('application',$1::jsonb) ON CONFLICT(state_key) DO UPDATE SET payload=EXCLUDED.payload,updated_at=NOW()`,[snapshot]
    )).then(()=>{pgLastError=null;}).catch(error=>{pgLastError=error;console.error("PostgreSQL persistence failed:",error.message);});
  }
  return pgWriteQueue;
}
async function initializePostgres() {
  if(!process.env.DATABASE_URL) return {type:"json-file",singleInstanceOnly:true};
  const {Pool}=require("pg");
  pgPool=new Pool({connectionString:process.env.DATABASE_URL,ssl:process.env.PGSSL==="false"?false:{rejectUnauthorized:process.env.PGSSL_REJECT_UNAUTHORIZED!=="false"},max:5,connectionTimeoutMillis:10000,idleTimeoutMillis:30000});
  await pgPool.query("SELECT 1");
  pgLockClient=await pgPool.connect();
  const lock=await pgLockClient.query("SELECT pg_try_advisory_lock(340034)");
  if(!lock.rows[0].pg_try_advisory_lock) throw new Error("هناك نسخة أخرى من التطبيق متصلة بقاعدة البيانات؛ التشغيل المتعدد غير مدعوم حالياً");
  await pgPool.query(fs.readFileSync(path.join(ROOT,"db","postgres-schema.sql"),"utf8"));
  const result=await pgPool.query("SELECT payload FROM km_app_state WHERE state_key='application'");
  if(result.rows.length) {
    const stored=result.rows[0].payload;
    if(!stored||typeof stored!=="object"||!Array.isArray(stored.releases)||!Array.isArray(stored.orders)||!stored.settings) throw new Error("بيانات PostgreSQL غير صالحة؛ تم إيقاف التشغيل لحماية البيانات");
    state=stored;
  } else {
    await pgPool.query(`INSERT INTO km_app_state(state_key,payload) VALUES ('application',$1::jsonb) ON CONFLICT(state_key) DO NOTHING`,[JSON.stringify(state)]);
  }
  await save();
  return {type:"postgresql",singleInstanceOnly:true};
}
function storageWritable() {
  const probe=path.join(DATA_DIR,`.write-check-${process.pid}-${Date.now()}`);
  try { fs.writeFileSync(probe,"ok",{flag:"wx",mode:0o600}); fs.unlinkSync(probe); return true; }
  catch { try { if(fs.existsSync(probe)) fs.unlinkSync(probe); } catch {} return false; }
}
function backupDatabase() {
  if(!fs.existsSync(DB_FILE)) return false;
  const dir=path.join(DATA_DIR,"backups"); fs.mkdirSync(dir,{recursive:true,mode:0o700});
  const stamp=new Date().toISOString().replace(/[:.]/g,"-");
  const target=path.join(dir,`snapshot-${stamp}`),tmp=target+".tmp";
  fs.mkdirSync(tmp,{recursive:true,mode:0o700});
  try {
    fs.copyFileSync(DB_FILE,path.join(tmp,"db.json")); fs.chmodSync(path.join(tmp,"db.json"),0o600);
    if(fs.existsSync(FILE_DIR)) fs.cpSync(FILE_DIR,path.join(tmp,"private_files"),{recursive:true});
    const files=[];
    const walk=(d,base=d)=>{if(!fs.existsSync(d))return;for(const ent of fs.readdirSync(d,{withFileTypes:true})){const f=path.join(d,ent.name);if(ent.isDirectory())walk(f,base);else if(ent.isFile())files.push({path:path.relative(base,f).split(path.sep).join("/"),size:fs.statSync(f).size,sha256:crypto.createHash("sha256").update(fs.readFileSync(f)).digest("hex")});}};
    const privateRoot=path.join(tmp,"private_files");
    walk(privateRoot);
    const dbPath=path.join(tmp,"db.json");
    const meta={version:APP_VERSION,createdAt:now(),databaseFile:"db.json",privateFiles:files.length,totalBytes:files.reduce((n,f)=>n+f.size,fs.statSync(dbPath).size),checksums:{"db.json":crypto.createHash("sha256").update(fs.readFileSync(dbPath)).digest("hex"),privateFiles:files}};
    fs.writeFileSync(path.join(tmp,"metadata.json"),JSON.stringify(meta,null,2),{mode:0o600}); fs.renameSync(tmp,target);
    const old=fs.readdirSync(dir).filter(x=>/^snapshot-/.test(x)&&fs.statSync(path.join(dir,x)).isDirectory()).sort();
    for(const name of old.slice(0,Math.max(0,old.length-3))) fs.rmSync(path.join(dir,name),{recursive:true,force:true});
    const legacy=fs.readdirSync(dir).filter(x=>/^db-.*\.json$/.test(x)).sort();
    for(const name of legacy.slice(0,Math.max(0,legacy.length-3))) try{fs.unlinkSync(path.join(dir,name));}catch{}
    return meta;
  } catch(e) { try{fs.rmSync(tmp,{recursive:true,force:true});}catch{} throw e; }
}
function validateBackupSnapshot(id) {
  if(!/^snapshot-[A-Za-z0-9T_-]{10,80}$/.test(String(id||""))) throw Object.assign(new Error("معرّف النسخة غير صالح"),{status:400});
  const dir=path.resolve(DATA_DIR,"backups",id);
  if(!dir.startsWith(path.resolve(DATA_DIR,"backups")+path.sep)) throw Object.assign(new Error("مسار النسخة غير آمن"),{status:400});
  const meta=JSON.parse(fs.readFileSync(path.join(dir,"metadata.json"),"utf8"));
  const dbPath=path.join(dir,"db.json");
  if(!meta.checksums||!meta.checksums["db.json"]||!Array.isArray(meta.checksums.privateFiles)||!fs.existsSync(dbPath)) throw Object.assign(new Error("هذه نسخة قديمة أو لا تحتوي على بصمات سلامة؛ لا يمكن استعادتها تلقائياً"),{status:409});
  const dbBytes=fs.readFileSync(dbPath),dbHash=crypto.createHash("sha256").update(dbBytes).digest("hex");
  if(!safeEqual(dbHash,meta.checksums["db.json"])) throw Object.assign(new Error("فشل فحص سلامة قاعدة البيانات داخل النسخة"),{status:409});
  const privateRoot=path.join(dir,"private_files"),listed=new Set();
  for(const item of meta.checksums.privateFiles){
    if(!item||typeof item.path!=="string"||path.isAbsolute(item.path)||item.path.split(/[\\/]/).includes("..")) throw Object.assign(new Error("قائمة ملفات النسخة غير آمنة"),{status:409});
    const file=path.resolve(privateRoot,item.path);
    if(!file.startsWith(path.resolve(privateRoot)+path.sep)||!fs.existsSync(file)||!fs.statSync(file).isFile()) throw Object.assign(new Error("أحد ملفات النسخة مفقود"),{status:409});
    const bytes=fs.readFileSync(file),hash=crypto.createHash("sha256").update(bytes).digest("hex");
    if(bytes.length!==item.size||!safeEqual(hash,item.sha256)) throw Object.assign(new Error("فشل فحص سلامة أحد الملفات داخل النسخة"),{status:409});
    listed.add(item.path);
  }
  const restored=JSON.parse(dbBytes.toString("utf8"));
  if(!restored||typeof restored!=="object"||!Array.isArray(restored.releases)||!Array.isArray(restored.orders)||!Array.isArray(restored.settings?Object.keys(restored.settings):null)) throw Object.assign(new Error("بنية قاعدة البيانات داخل النسخة غير صالحة"),{status:409});
  const ensureStoredPath=value=>{
    if(!value)return;
    const resolved=path.resolve(value);
    if(!resolved.startsWith(FILE_DIR+path.sep)) throw Object.assign(new Error("تحتوي النسخة على مسار ملف خارج مجلد الملفات الخاصة"),{status:409});
    const rel=path.relative(FILE_DIR,resolved).split(path.sep).join("/");
    if(!listed.has(rel)) throw Object.assign(new Error("ملف مرتبط بقاعدة البيانات غير موجود في النسخة"),{status:409});
  };
  restored.releases.forEach(r=>ensureStoredPath(r.filePath));
  restored.orders.forEach(o=>ensureStoredPath(o.receiptPath));
  return {dir,meta,state:restored,privateRoot};
}
function restoreBackupSnapshot(id) {
  if(activeDownloadIds.size) throw Object.assign(new Error("لا يمكن الاستعادة أثناء وجود تنزيل نشط"),{status:409});
  const snapshot=validateBackupSnapshot(id);
  save();
  const safetyBackup=backupDatabase();
  const tempFiles=path.join(DATA_DIR,`.restore-files-${uid()}`),oldFiles=path.join(DATA_DIR,`.restore-old-${uid()}`),tempDb=DB_FILE+`.restore-${uid()}`;
  const previousDb=fs.readFileSync(DB_FILE);
  let movedOld=false,movedNew=false,dbReplaced=false;
  try {
    fs.mkdirSync(tempFiles,{recursive:true,mode:0o700});
    if(fs.existsSync(snapshot.privateRoot)) fs.cpSync(snapshot.privateRoot,tempFiles,{recursive:true});
    fs.writeFileSync(tempDb,JSON.stringify(snapshot.state,null,2),{mode:0o600});
    if(fs.existsSync(FILE_DIR)){fs.renameSync(FILE_DIR,oldFiles);movedOld=true;}
    fs.renameSync(tempFiles,FILE_DIR);movedNew=true;
    fs.renameSync(tempDb,DB_FILE);dbReplaced=true;
    state=snapshot.state;
    audit("backup_restored",{backupId:id,safetyBackupAt:safetyBackup?.createdAt||null});
    save();
    if(movedOld) fs.rmSync(oldFiles,{recursive:true,force:true});
    return {restoredAt:now(),backupId:id,safetyBackupAt:safetyBackup?.createdAt||null};
  } catch(e) {
    try { if(movedNew&&fs.existsSync(FILE_DIR))fs.rmSync(FILE_DIR,{recursive:true,force:true}); if(movedOld&&fs.existsSync(oldFiles))fs.renameSync(oldFiles,FILE_DIR); if(dbReplaced){const rollbackDb=DB_FILE+`.rollback-${uid()}`;fs.writeFileSync(rollbackDb,previousDb,{mode:0o600});fs.renameSync(rollbackDb,DB_FILE);state=JSON.parse(previousDb.toString("utf8"));} } catch(rollbackError) { console.error("Restore rollback failed:",rollbackError.message); }
    try { if(fs.existsSync(tempFiles))fs.rmSync(tempFiles,{recursive:true,force:true}); if(fs.existsSync(tempDb))fs.unlinkSync(tempDb); } catch {}
    throw e;
  }
}
if (!fs.existsSync(DB_FILE)) { state.migratedManifest=true; save(); }
function audit(action, details={}) {
  state.audit.unshift({id:uid(),action,details,at:now()});
  state.audit=state.audit.slice(0,1000);
}
function tokenSign(payload) {
  const p=Buffer.from(JSON.stringify(payload)).toString("base64url");
  return p+"."+crypto.createHmac("sha256",SECRET).update(p).digest("base64url");
}
function tokenVerify(token) {
  try {
    if (!SECRET || SECRET.length<32) return null;
    const [p,s]=String(token).split(".");
    const expected=crypto.createHmac("sha256",SECRET).update(p).digest("base64url");
    if (!safeEqual(s,expected)) return null;
    const data=JSON.parse(Buffer.from(p,"base64url").toString());
    return data.exp>Date.now()?data:null;
  } catch { return null; }
}
function cookieMap(req) {
  const out={};
  for (const part of (req.headers.cookie||"").split(";")) {
    const i=part.indexOf("="); if(i>0) out[part.slice(0,i).trim()]=decodeURIComponent(part.slice(i+1).trim());
  }
  return out;
}
function isAdmin(req) { const p=tokenVerify(cookieMap(req).km_admin||""); return !!p&&p.role==="admin"; }
function securityHeaders() {
  const headers={"X-Content-Type-Options":"nosniff","X-Frame-Options":"DENY","Referrer-Policy":"strict-origin-when-cross-origin","Permissions-Policy":"camera=(), microphone=(), geolocation=()","Cross-Origin-Opener-Policy":"same-origin","Cross-Origin-Resource-Policy":"same-origin","Content-Security-Policy":"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'"};
  if(process.env.NODE_ENV==="production") headers["Strict-Transport-Security"]="max-age=31536000; includeSubDomains";
  return headers;
}
function sendJSON(res,status,data,headers={}) {
  const finish=(finalStatus,finalData)=>{
    if(res.headersSent||res.destroyed)return;
    res.writeHead(finalStatus,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store",...securityHeaders(),...headers});
    res.end(JSON.stringify(finalData));
  };
  if(pgPool) {
    pgWriteQueue.then(()=>{
      if(pgLastError) finish(503,{error:"تعذر حفظ البيانات في قاعدة البيانات. لم يتم اعتماد العملية؛ حاول مرة أخرى.",code:"DATABASE_WRITE_FAILED"});
      else finish(status,data);
    }).catch(()=>finish(503,{error:"تعذر تأكيد حفظ البيانات في قاعدة البيانات.",code:"DATABASE_WRITE_FAILED"}));
  } else finish(status,data);
}
function readBody(req,limit=MAX_FILE*1.4+200000) {
  return new Promise((resolve,reject)=>{
    const chunks=[]; let size=0, done=false;
    req.on("data",c=>{
      if(done)return;
      size+=c.length;
      if(size>limit){done=true;chunks.length=0;reject(Object.assign(new Error("حجم البيانات أكبر من الحد المسموح"),{status:413}));return;}
      chunks.push(c);
    });
    req.on("end",()=>{if(done)return;try{resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")||"{}"));}catch{reject(Object.assign(new Error("بيانات JSON غير صالحة"),{status:400}));}});
    req.on("error",e=>{if(!done){done=true;reject(e);}});
  });
}
function decodeDataURL(data, maxBytes) {
  const m=/^data:([^;,]+);base64,([A-Za-z0-9+/=\r\n]+)$/.exec(String(data||""));
  if(!m) throw Object.assign(new Error("صيغة الملف غير صحيحة"),{status:400});
  const buf=Buffer.from(m[2].replace(/\s/g,""),"base64");
  if(!buf.length || buf.length>maxBytes) throw Object.assign(new Error("حجم الملف يتجاوز الحد المسموح"),{status:413});
  return {mime:m[1],buffer:buf};
}
function storeDataURL(data, name, id, maxBytes) {
  const {mime,buffer}=decodeDataURL(data,maxBytes);
  const original=path.basename(clean(name,240)).replace(/[\u0000-\u001f\u007f]/g,"");
  const ext=path.extname(original).replace(/[^.\w-]/g,"").slice(0,12) || ".bin";
  // Reject MIME spoofing for common formats while still allowing arbitrary user file types.
  const signatures={"application/pdf":"%PDF-","image/png":"\x89PNG\r\n\x1a\n","image/jpeg":"\xff\xd8\xff","image/webp":"RIFF","image/gif":"GIF8","application/zip":"PK\x03\x04"};
  const sig=signatures[mime];
  if(sig && !buffer.subarray(0,Buffer.byteLength(sig,"binary")).equals(Buffer.from(sig,"binary"))) throw Object.assign(new Error("محتوى الملف لا يطابق نوعه المعلن"),{status:400});
  if(mime==="image/webp" && buffer.toString("ascii",8,12)!=="WEBP") throw Object.assign(new Error("ملف WEBP غير صالح"),{status:400});
  const file=path.join(FILE_DIR,id+ext),tmp=file+".tmp";
  fs.writeFileSync(tmp,buffer,{flag:"wx",mode:0o600}); fs.renameSync(tmp,file);
  return {filePath:file,fileName:original||("file"+ext),mime,size:buffer.length,sha256:crypto.createHash("sha256").update(buffer).digest("hex")};
}
const activeDownloadIds=new Set();
function recoverStuckDownloads() {
  const cutoff=Date.now()-30*60*1000; let changed=false;
  for (const o of state.orders) {
    if (o.status==="download_in_progress" && !activeDownloadIds.has(o.id) && Date.parse(o.downloadStartedAt||0)<cutoff) {
      o.status="approved"; delete o.downloadStartedAt; o.recoveryNote="تمت استعادة رابط التنزيل بعد توقف غير مكتمل";
      audit("download_recovered",{orderId:o.id}); changed=true;
    }
  }
  if(changed) save();
}
recoverStuckDownloads();
setInterval(recoverStuckDownloads,5*60*1000).unref();
function egyptIntl(phone) { const p=String(phone||"").replace(/\D/g,""); return p.startsWith("0")?"+20"+p.slice(1):p.startsWith("20")?"+"+p:"+"+p; }
async function sendCustomerNotifications(order,event) {
  if(order.notificationsConsent!==true){order.notifications={status:"not_consented"};save();return;}
  const messages={
    submitted:"تم استلام طلبك، وسيتم مراجعة الدفع قبل إتاحة التنزيل.",
    gateway_paid:"تم تأكيد الدفع الإلكتروني بنجاح، وطلبك الآن بانتظار موافقة المدير قبل إتاحة التنزيل.",
    approved:"تم اعتماد طلبك. افتح صفحة متابعة الطلب وأدخل رقم الطلب ورقم هاتفك للحصول على رابط التنزيل.",
    rejected:"نعتذر، تم رفض طلبك. يرجى التواصل مع الإدارة لمراجعة التفاصيل.",
  };
  const message=`كهربا مصر: ${messages[event]||messages.submitted} رقم الطلب: ${order.id} — ${order.amount} جنيه.`;
  const phone=egyptIntl(order.customerPhone);
  const jobs=[];
  if(SMS_ENABLED){
    const auth=Buffer.from(`${process.env.TWILIO_ACCOUNT_SID}:${process.env.TWILIO_AUTH_TOKEN}`).toString("base64");
    const body=new URLSearchParams({To:phone,From:process.env.TWILIO_FROM_NUMBER,Body:message});
    jobs.push(fetch(`https://api.twilio.com/2010-04-01/Accounts/${process.env.TWILIO_ACCOUNT_SID}/Messages.json`,{method:"POST",headers:{Authorization:`Basic ${auth}`,"Content-Type":"application/x-www-form-urlencoded"},body,signal:AbortSignal.timeout(15000)}).then(async r=>{if(!r.ok)throw new Error(`SMS provider HTTP ${r.status}`);return "sms";}));
  }
  if(WA_ENABLED){
    const payload={messaging_product:"whatsapp",to:phone.replace(/^\+/,""),type:"template",template:{name:process.env.WHATSAPP_TEMPLATE_NAME,language:{code:process.env.WHATSAPP_TEMPLATE_LANGUAGE||"ar"},components:[{type:"body",parameters:[{type:"text",text:order.id},{type:"text",text:messages[event]||messages.submitted},{type:"text",text:String(order.amount)}]}]}};
    jobs.push(fetch(`https://graph.facebook.com/${process.env.WHATSAPP_API_VERSION||"v27.0"}/${process.env.WHATSAPP_PHONE_NUMBER_ID}/messages`,{method:"POST",headers:{Authorization:`Bearer ${process.env.WHATSAPP_TOKEN}`,"Content-Type":"application/json"},body:JSON.stringify(payload),signal:AbortSignal.timeout(15000)}).then(async r=>{if(!r.ok)throw new Error(`WhatsApp provider HTTP ${r.status}`);return "whatsapp";}));
  }
  const results=await Promise.allSettled(jobs);
  order.notifications=order.notifications||{};
  for(let i=0;i<results.length;i++){const channel=jobs.length===2?(i===0?"sms":"whatsapp"):(SMS_ENABLED?"sms":"whatsapp");order.notifications[channel]=results[i].status==="fulfilled"?{status:"sent",at:now()}:{status:"failed",at:now(),error:String(results[i].reason?.message||"تعذر الإرسال").slice(0,180)};}
  if(!jobs.length) order.notifications={status:"not_configured"};
  save();
}
function paymobHmacValid(obj,received) {
  try {
    const fields=[obj.amount_cents,obj.created_at,obj.currency,obj.error_occured,obj.has_parent_transaction,obj.id,obj.integration_id,obj.is_3d_secure,obj.is_auth,obj.is_capture,obj.is_refunded,obj.is_standalone_payment,obj.is_voided,obj.order.id,obj.owner,obj.pending,obj.source_data.pan,obj.source_data.sub_type,obj.source_data.type,obj.success];
    if(fields.some(v=>v===undefined||v===null)) return false;
    const value=fields.map(v=>typeof v==="boolean"?String(v):String(v)).join("");
    const expected=crypto.createHmac("sha512",process.env.PAYMOB_HMAC_SECRET).update(value).digest("hex");
    return safeEqual(expected,String(received||""));
  } catch { return false; }
}
function totals() {
  const streams=state.releases.reduce((s,r)=>s+num(r.streams),0);
  const usd=state.releases.reduce((s,r)=>s+num(r.matchedUsd),0);
  const paid=state.orders.filter(o=>["approved","downloaded"].includes(o.status)).reduce((s,o)=>s+num(o.amount),0);
  const expenses=state.expenses.reduce((s,e)=>s+(e.currency==="USD"?num(e.amount)*num(state.settings.fxRate,50.5):num(e.amount)),0);
  const fx=num(state.settings.fxRate,50.5), dsr=num(state.settings.dsrUsd);
  const partnerPayouts=state.partners.map(p=>({name:p.name,share:p.share,usd:(usd-dsr)*p.share/100,egp:(usd-dsr)*p.share/100*fx}));
  return {streams,usd,egp:usd*fx,dsrUsd:dsr,dsrEgp:dsr*fx,netUsd:usd-dsr,netEgp:(usd-dsr)*fx,downloadRevenueEgp:paid,expensesEgp:expenses,operatingBalanceEgp:paid-expenses,partnerPayouts};
}
function csvCell(v) { let value=String(v??""); if(/^[\s]*[=+@\-]/.test(value)) value="\'"+value; return '"'+value.replace(/"/g,'""')+'"'; }
function sendFile(res,file,name,contentType) {
  if(!file||!fs.existsSync(file)) return sendJSON(res,404,{error:"الملف غير موجود"});
  res.writeHead(200,{...securityHeaders(),"Content-Type":contentType||MIME[path.extname(file).toLowerCase()]||"application/octet-stream","Content-Disposition":`attachment; filename*=UTF-8''${encodeURIComponent(name||path.basename(file))}`,"X-Content-Type-Options":"nosniff","Cache-Control":"private, no-store"});
  const stream=fs.createReadStream(file); stream.on("error",()=>{if(!res.headersSent)sendJSON(res,500,{error:"تعذر قراءة الملف"});}); stream.pipe(res);
}
const attempts=new Map();
let lastAttemptCleanup=0;
function clientKey(req) {
  const chain=String(req.headers["x-forwarded-for"]||"").split(",").map(x=>x.trim()).filter(Boolean);
  // Reverse proxies append the observed client address; use the last hop to avoid trusting a client-supplied first value.
  return chain.at(-1) || req.socket.remoteAddress || "unknown";
}
function rateLimit(key,max=8,windowMs=15*60*1000) {
  const t=Date.now();
  if(t-lastAttemptCleanup>5*60*1000 || attempts.size>10000){
    for(const [k,values] of attempts){const fresh=values.filter(x=>t-x<windowMs);if(fresh.length)attempts.set(k,fresh);else attempts.delete(k);}
    lastAttemptCleanup=t;
  }
  const a=(attempts.get(key)||[]).filter(x=>t-x<windowMs);
  a.push(t); attempts.set(key,a); return a.length<=max;
}
function validateOrigin(req) {
  if (!req.headers.origin) return true;
  try { return new URL(req.headers.origin).host===req.headers.host; } catch { return false; }
}
const app=http.createServer(async(req,res)=>{
  const url=new URL(req.url,"http://localhost"), p=url.pathname;
  try {
    if(req.method==="GET" && (p==="/"||p==="/order-status"||p==="/payment/complete"||p==="/favicon.ico")) {
      const file=p==="/favicon.ico"?path.join(ROOT,"public","favicon.ico"):path.join(ROOT,"public","index.html");
      if(!fs.existsSync(file)) return sendJSON(res,404,{error:"غير موجود"});
      res.writeHead(200,{"Content-Type":MIME[path.extname(file)]||"text/html; charset=utf-8",...securityHeaders(),"Cache-Control":"no-cache"}); return fs.createReadStream(file).pipe(res);
    }
    if(req.method==="GET" && p==="/health") return sendJSON(res,200,{ok:true,service:"kahraba-masr",version:APP_VERSION});
    if(req.method==="GET" && p==="/ready") {
      const checks={storageWritable:storageWritable(),databaseConnected:!process.env.DATABASE_URL||!!pgPool&&!pgLastError,adminConfigured:!!(process.env.ADMIN_USERNAME&&process.env.ADMIN_PASSWORD&&SECRET.length>=32),privateFilesDirectory:fs.existsSync(FILE_DIR)};
      const ready=Object.values(checks).every(Boolean);
      return sendJSON(res,ready?200:503,{ok:ready,version:APP_VERSION,checks,payments:{vodafoneCash:true,paymob:PAYMOB_ENABLED},notifications:{whatsapp:WA_ENABLED,sms:SMS_ENABLED},database:{type:process.env.DATABASE_URL?"postgresql":"json-file",singleInstanceOnly:true,persistenceError:pgLastError?"write-failed":null}});
    }
    if(req.method==="GET" && p==="/api/public") return sendJSON(res,200,{
      settings:{price:PRICE,phone:state.settings.vodafoneCash,paymobEnabled:PAYMOB_ENABLED,manualCashEnabled:true},
      releases:state.releases.map(({id,title,description,createdAt})=>({id,title,description,createdAt,hasFile:!!(title && state.releases.find(r=>r.id===id)?.filePath)}))
    });
    if(req.method==="POST" && p==="/api/admin/login") {
      if(!validateOrigin(req)) return sendJSON(res,403,{error:"طلب غير موثوق"});
      const b=await readBody(req,10000);
      const ipKey="login-ip:"+clientKey(req);
      const loginKey=ipKey+":"+sha(String(b.username||"").toLowerCase());
      if(!rateLimit(ipKey,18,15*60*1000) || !rateLimit(loginKey,6,15*60*1000)) return sendJSON(res,429,{error:"تم إيقاف محاولات الدخول مؤقتاً لهذا الاتصال أو الحساب. حاول بعد 15 دقيقة."});
      if(!SECRET || SECRET.length<32) return sendJSON(res,503,{error:"يجب ضبط JWT_SECRET بطول 32 حرفاً على الأقل في إعدادات الاستضافة"});
      if(!process.env.ADMIN_USERNAME||!process.env.ADMIN_PASSWORD) return sendJSON(res,503,{error:"أضف ADMIN_USERNAME و ADMIN_PASSWORD في إعدادات الاستضافة"});
      if(!safeEqual(b.username,process.env.ADMIN_USERNAME)||!safeEqual(sha(b.password||""),sha(process.env.ADMIN_PASSWORD))) return sendJSON(res,401,{error:"اسم المستخدم أو كلمة المرور غير صحيحة"});
      const t=tokenSign({role:"admin",exp:Date.now()+4*60*60*1000});
      audit("admin_login_success",{username:clean(process.env.ADMIN_USERNAME,80)}); save();
      return sendJSON(res,200,{ok:true},{"Set-Cookie":`km_admin=${encodeURIComponent(t)}; HttpOnly; SameSite=Strict; Path=/; Max-Age=14400${process.env.NODE_ENV==="production"?"; Secure":""}`});
    }
    if(req.method==="POST" && p==="/api/admin/logout") {
      if(!isAdmin(req)) return sendJSON(res,401,{error:"يلزم تسجيل دخول المدير"});
      if(!validateOrigin(req)) return sendJSON(res,403,{error:"طلب غير موثوق"});
      audit("admin_logout"); save();
      return sendJSON(res,200,{ok:true},{"Set-Cookie":`km_admin=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0${process.env.NODE_ENV==="production"?"; Secure":""}`});
    }
    if(p.startsWith("/api/admin/") && !isAdmin(req)) return sendJSON(res,401,{error:"يلزم تسجيل دخول المدير"});
    if(p.startsWith("/api/admin/") && !validateOrigin(req)) return sendJSON(res,403,{error:"طلب غير موثوق"});
    if(req.method==="GET" && p==="/api/admin/dashboard") {
      const t=totals();
      return sendJSON(res,200,{settings:state.settings,releases:state.releases.map(({filePath,...r})=>r),partners:state.partners,orders:state.orders.map(o=>({...o,hasReceipt:!!o.receiptPath,receiptPath:undefined,downloadToken:undefined})),expenses:state.expenses,audit:state.audit.slice(0,100),totals:t,revenue:{paid:t.downloadRevenueEgp,pending:state.orders.filter(o=>["payment_submitted","gateway_pending","gateway_paid_pending_admin"].includes(o.status)).reduce((s,o)=>s+num(o.amount),0)},orderCounts:{total:state.orders.length,paymentReview:state.orders.filter(o=>o.status==="payment_submitted").length,gatewayReview:state.orders.filter(o=>o.status==="gateway_paid_pending_admin").length,approved:state.orders.filter(o=>o.status==="approved").length,downloaded:state.orders.filter(o=>o.status==="downloaded").length,rejected:state.orders.filter(o=>o.status==="rejected").length}});
    }
    if(req.method==="GET" && p==="/api/admin/audit") {
      const limit=Math.min(200,Math.max(1,Number(url.searchParams.get("limit"))||50));
      const offset=Math.max(0,Number(url.searchParams.get("offset"))||0);
      const action=clean(url.searchParams.get("action"),80);
      const entries=action?state.audit.filter(x=>x.action===action):state.audit;
      return sendJSON(res,200,{total:entries.length,limit,offset,items:entries.slice(offset,offset+limit)});
    }
    if(req.method==="GET" && p==="/api/admin/backups") {
      const dir=path.join(DATA_DIR,"backups");
      const backups=fs.existsSync(dir)?fs.readdirSync(dir).filter(x=>/^snapshot-/.test(x)).sort().reverse().map(name=>{
        try { const meta=JSON.parse(fs.readFileSync(path.join(dir,name,"metadata.json"),"utf8")); return {id:name,...meta,restorable:!!(meta.checksums&&meta.checksums["db.json"]&&Array.isArray(meta.checksums.privateFiles))}; } catch { return {id:name,valid:false,restorable:false}; }
      }):[];
      return sendJSON(res,200,{backups,retention:3,scope:"database-and-private-files"});
    }
    if(req.method==="POST" && p==="/api/admin/backups") {
      audit("manual_full_backup_requested"); save();
      const meta=backupDatabase();
      return sendJSON(res,201,{ok:true,backup:meta,scope:"database-and-private-files",note:"نسخة محلية على قرص الاستضافة؛ يلزم نسخها خارجياً للحماية من فقد القرص."});
    }
    const restoreMatch=p.match(/^\/api\/admin\/backups\/(snapshot-[A-Za-z0-9T_-]{10,80})\/restore$/);
    if(req.method==="POST" && restoreMatch) {
      const b=await readBody(req,5000);
      if(b.confirmation!=="RESTORE") return sendJSON(res,400,{error:"اكتب RESTORE في حقل التأكيد لتنفيذ الاستعادة"});
      const result=restoreBackupSnapshot(restoreMatch[1]);
      return sendJSON(res,200,{ok:true,...result,note:"تمت الاستعادة. أُنشئت نسخة أمان من البيانات السابقة قبل الاستبدال."});
    }
    if(req.method==="POST" && p==="/api/admin/releases") {
      const b=await readBody(req); if(!clean(b.title)) return sendJSON(res,400,{error:"اسم الإصدار مطلوب"});
      const r={id:uid(),title:clean(b.title),description:clean(b.description,2000),streams:Math.max(0,num(b.streams)),matchedUsd:Math.max(0,num(b.matchedUsd)),fileName:"",filePath:"",downloads:0,createdAt:now()};
      if(b.fileData) Object.assign(r,storeDataURL(b.fileData,b.fileName||b.title,r.id,MAX_FILE));
      state.releases.unshift(r); audit("release_created",{id:r.id,title:r.title}); save(); return sendJSON(res,201,{ok:true,release:r});
    }
    const releaseMatch=p.match(/^\/api\/admin\/releases\/([a-f0-9-]+)$/);
    if(releaseMatch && req.method==="PUT") {
      const b=await readBody(req),r=state.releases.find(x=>x.id===releaseMatch[1]); if(!r)return sendJSON(res,404,{error:"الإصدار غير موجود"});
      r.title=clean(b.title)||r.title; r.description=clean(b.description,2000); r.streams=Math.max(0,num(b.streams)); r.matchedUsd=Math.max(0,num(b.matchedUsd));
      if(b.fileData){const old=r.filePath;const saved=storeDataURL(b.fileData,b.fileName||b.title,r.id,MAX_FILE);Object.assign(r,saved);if(old&&old!==saved.filePath)try{fs.unlinkSync(old)}catch{}}
      audit("release_updated",{id:r.id});save();return sendJSON(res,200,{ok:true});
    }
    if(releaseMatch && req.method==="DELETE") {
      const i=state.releases.findIndex(x=>x.id===releaseMatch[1]);if(i<0)return sendJSON(res,404,{error:"غير موجود"});
      const r=state.releases.splice(i,1)[0];if(r.filePath)try{fs.unlinkSync(r.filePath)}catch{}
      state.orders.filter(o=>o.releaseId===r.id&&o.status!=="downloaded").forEach(o=>{o.status="cancelled";o.downloadToken=null;});
      audit("release_deleted",{id:r.id});save();return sendJSON(res,200,{ok:true});
    }
    if(req.method==="POST" && p==="/api/admin/settings") {
      const b=await readBody(req);
      if(b.vodafoneCash!==undefined){const n=String(b.vodafoneCash).replace(/\s/g,"");if(!phoneOK(n))return sendJSON(res,400,{error:"رقم فودافون كاش غير صالح"});state.settings.vodafoneCash=n;}
      if(b.fxRate!==undefined){const v=Number(b.fxRate);if(!(v>0&&v<10000))return sendJSON(res,400,{error:"سعر الصرف غير صالح"});state.settings.fxRate=v;}
      if(b.dsrUsd!==undefined){const v=Number(b.dsrUsd);if(!Number.isFinite(v)||v<0)return sendJSON(res,400,{error:"قيمة DSR غير صالحة"});state.settings.dsrUsd=v;}
      audit("settings_updated");save();return sendJSON(res,200,{ok:true});
    }
    if(req.method==="POST" && p==="/api/admin/partners") {
      const b=await readBody(req);if(!Array.isArray(b.partners)||!b.partners.length||b.partners.some(x=>!clean(x.name)||!Number.isFinite(Number(x.share))||Number(x.share)<0))return sendJSON(res,400,{error:"بيانات الشركاء غير صالحة"});
      const sum=b.partners.reduce((s,x)=>s+Number(x.share),0);if(Math.abs(sum-100)>.001)return sendJSON(res,400,{error:`مجموع النسب يجب أن يساوي 100% (الحالي ${sum}%)`});
      state.partners=b.partners.map(x=>({name:clean(x.name),share:Number(x.share)}));audit("partners_updated");save();return sendJSON(res,200,{ok:true});
    }
    if(req.method==="POST" && p==="/api/admin/expenses") {
      const b=await readBody(req);const amount=Number(b.amount);if(!clean(b.description)||!Number.isFinite(amount)||amount<=0)return sendJSON(res,400,{error:"أدخل وصف المصروف ومبلغاً صحيحاً"});
      state.expenses.unshift({id:uid(),description:clean(b.description),amount,currency:b.currency==="USD"?"USD":"EGP",date:clean(b.date,30)||now(),createdAt:now()});audit("expense_added");save();return sendJSON(res,201,{ok:true});
    }
    if(req.method==="DELETE" && (p.match(/^\/api\/admin\/expenses\/([a-f0-9-]+)$/))) {
      const id=p.split("/").pop(),i=state.expenses.findIndex(x=>x.id===id);if(i<0)return sendJSON(res,404,{error:"المصروف غير موجود"});state.expenses.splice(i,1);save();return sendJSON(res,200,{ok:true});
    }
    if(req.method==="GET" && p==="/api/admin/export.csv") {
      const rows=[["النوع","التاريخ","الاسم/الوصف","المبلغ","العملة","الحالة","المرجع"]];
      state.orders.forEach(o=>rows.push(["طلب تنزيل",o.createdAt,o.customerName,o.amount,"EGP",o.status,o.paymentReference]));
      state.expenses.forEach(e=>rows.push(["مصروف",e.date,e.description,e.amount,e.currency,"مسجل",""]));
      state.releases.forEach(r=>rows.push(["إيراد منصات",r.createdAt,r.title,r.matchedUsd,"USD","مسجل",r.streams]));
      const csv="\uFEFF"+rows.map(row=>row.map(csvCell).join(",")).join("\r\n");
      res.writeHead(200,{"Content-Type":"text/csv; charset=utf-8","Content-Disposition":"attachment; filename=kahraba-masr-report.csv","Cache-Control":"no-store"});return res.end(csv);
    }
    const receiptMatch=p.match(/^\/api\/admin\/orders\/([a-f0-9-]+)\/receipt$/);
    if(receiptMatch&&req.method==="GET") {
      const o=state.orders.find(x=>x.id===receiptMatch[1]);if(!o||!o.receiptPath)return sendJSON(res,404,{error:"إيصال الدفع غير موجود"});
      return sendFile(res,o.receiptPath,o.receiptName,o.receiptMime);
    }
    const decision=p.match(/^\/api\/admin\/orders\/([a-f0-9-]+)\/(approve|reject)$/);
    if(decision&&req.method==="POST") {
      const o=state.orders.find(x=>x.id===decision[1]);if(!o)return sendJSON(res,404,{error:"الطلب غير موجود"});
      if(!["payment_submitted","gateway_paid_pending_admin"].includes(o.status))return sendJSON(res,409,{error:"تمت معالجة الطلب من قبل أو لم يصل تأكيد الدفع الإلكتروني"});
      if(decision[2]==="approve"){
        if(o.paymentMethod==="paymob"&&o.status!=="gateway_paid_pending_admin")return sendJSON(res,409,{error:"لم يصل تأكيد الدفع الإلكتروني بعد"});
        const r=state.releases.find(x=>x.id===o.releaseId);if(!r||!r.filePath||!fs.existsSync(r.filePath))return sendJSON(res,400,{error:"لا يمكن اعتماد الطلب: ملف التنزيل غير موجود"});
        o.status="approved";o.approvedAt=now();o.downloadToken=crypto.randomBytes(32).toString("hex");o.tokenExpires=Date.now()+7*24*60*60*1000;o.downloadCount=0;
      } else {o.status="rejected";o.rejectedAt=now();}
      audit("order_"+decision[2],{orderId:o.id,paymentMethod:o.paymentMethod||"vodafone_cash"});save();
      sendCustomerNotifications(o,decision[2]).catch(e=>console.error("Notification error:",e.message));
      return sendJSON(res,200,{ok:true,status:o.status,customerStatusUrl:`/order-status?id=${o.id}`,downloadUrl:o.status==="approved"?`/download/${o.downloadToken}`:null});
    }
    if(req.method==="POST" && p==="/api/orders") {
      if(!rateLimit("orders:"+(clientKey(req)),12,15*60*1000))return sendJSON(res,429,{error:"تم تجاوز عدد الطلبات المسموح به. حاول لاحقاً."});
      const b=await readBody(req,Math.max(MAX_RECEIPT*1.5,15000000));
      const r=state.releases.find(x=>x.id===b.releaseId);if(!r)return sendJSON(res,404,{error:"الإصدار غير موجود"});
      if(!r.filePath)return sendJSON(res,400,{error:"هذا الإصدار لم يرفق به ملف قابل للتنزيل حالياً"});
      const customerName=clean(b.customerName),customerPhone=String(b.customerPhone||"").replace(/\s/g,""),ref=clean(b.paymentReference,100);
      const paymentMethod=b.paymentMethod==="paymob"?"paymob":"vodafone_cash";
      if(!customerName||!phoneOK(customerPhone))return sendJSON(res,400,{error:"أدخل الاسم ورقم هاتف مصري صحيح"});
      if(paymentMethod==="vodafone_cash"&&!ref)return sendJSON(res,400,{error:"أدخل رقم عملية فودافون كاش"});
      if(paymentMethod==="paymob"&&!PAYMOB_ENABLED)return sendJSON(res,503,{error:"الدفع الإلكتروني غير مفعّل بعد. أكمل بيانات Paymob في إعدادات الاستضافة."});
      const customerEmail=clean(b.customerEmail,180);
      if(paymentMethod==="paymob"&&!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(customerEmail))return sendJSON(res,400,{error:"أدخل بريدًا إلكترونيًا صحيحًا لإتمام الدفع الإلكتروني"});
      if(paymentMethod==="paymob"){
        const recent=state.orders.find(o=>o.paymentMethod==="paymob"&&o.releaseId===r.id&&o.customerPhone===customerPhone&&["gateway_pending","gateway_paid_pending_admin"].includes(o.status)&&Date.now()-Date.parse(o.createdAt||0)<10*60*1000);
        if(recent)return sendJSON(res,409,{error:"يوجد طلب دفع إلكتروني حديث لهذا الإصدار ورقم الهاتف. تابع الطلب الحالي بدلاً من إنشاء عملية دفع مكررة.",orderId:recent.id});
      }
      if(paymentMethod==="vodafone_cash"){
        const duplicate=state.orders.find(o=>o.paymentReference&&o.paymentReference.toLowerCase()===ref.toLowerCase());
        if(duplicate)return sendJSON(res,409,{error:"رقم عملية الدفع مستخدم بالفعل في طلب آخر"});
      }
      const order={id:uid(),releaseId:r.id,releaseTitle:r.title,customerName,customerPhone,customerEmail,paymentReference:ref,paymentMethod,notificationsConsent:b.notificationsConsent===true,amount:PRICE,status:paymentMethod==="paymob"?"gateway_pending":"payment_submitted",createdAt:now(),downloadCount:0};
      if(paymentMethod==="vodafone_cash"&&b.receiptData){const receipt=decodeDataURL(b.receiptData,MAX_RECEIPT);if(!["image/jpeg","image/png","image/webp","application/pdf"].includes(receipt.mime))return sendJSON(res,400,{error:"صيغة الإيصال يجب أن تكون JPG أو PNG أو WEBP أو PDF"});const saved=storeDataURL(b.receiptData,b.receiptName||"payment-receipt.jpg",order.id+"-receipt",MAX_RECEIPT);Object.assign(order,{receiptPath:saved.filePath,receiptName:clean(b.receiptName||"إيصال الدفع",200),receiptMime:receipt.mime});}
      if(paymentMethod==="paymob"){
        const nameParts=customerName.split(/\s+/);const first=nameParts.shift()||"Customer",last=nameParts.join(" ")||"NA";
        const payload={amount:PRICE*100,currency:"EGP",payment_methods:[Number(process.env.PAYMOB_INTEGRATION_ID)],items:[{name:r.title,amount:PRICE*100,description:`تنزيل إصدار ${r.title}`,quantity:1}],billing_data:{first_name:first,last_name:last,email:customerEmail,phone_number:egyptIntl(customerPhone),apartment:"NA",floor:"NA",street:"NA",building:"NA",shipping_method:"NA",postal_code:"NA",city:"NA",country:"EGY",state:"NA"},customer:{first_name:first,last_name:last,email:customerEmail},special_reference:order.id,extras:{kahraba_order_id:order.id},notification_url:`${APP_BASE_URL}/api/paymob/webhook`,redirection_url:`${APP_BASE_URL}/payment/complete`};
        if(!Number.isInteger(Number(process.env.PAYMOB_INTEGRATION_ID)))return sendJSON(res,503,{error:"PAYMOB_INTEGRATION_ID غير مضبوط"});
        if(!APP_BASE_URL||!/^https:\/\//i.test(APP_BASE_URL))return sendJSON(res,503,{error:"اضبط APP_BASE_URL على عنوان HTTPS الفعلي للموقع قبل تفعيل Paymob"});
        // Persist the pending order before the network call so concurrent submissions cannot
        // create two gateway intentions for the same customer and release.
        state.orders.unshift(order); audit("paymob_intention_requested",{orderId:order.id}); save();
        let response, result;
        try {
          response=await fetch(`${PAYMOB_BASE}/v1/intention/`,{method:"POST",headers:{Authorization:`Token ${process.env.PAYMOB_SECRET_KEY}`,"Content-Type":"application/json"},body:JSON.stringify(payload),signal:AbortSignal.timeout(20000)});
          result=await response.json().catch(()=>({}));
        } catch(error) {
          order.status="gateway_failed"; order.gatewayFailureAt=now(); audit("paymob_intention_failed",{orderId:order.id,reason:"network_error"}); save();
          return sendJSON(res,502,{error:"تعذر الاتصال ببوابة الدفع. يمكنك إنشاء طلب جديد بعد تحديث الحالة."});
        }
        if(!response.ok||!result.client_secret){order.status="gateway_failed";order.gatewayFailureAt=now();audit("paymob_intention_failed",{orderId:order.id,reason:"gateway_response"});save();return sendJSON(res,502,{error:"تعذر إنشاء جلسة الدفع الإلكتروني. راجع إعدادات Paymob."});}
        order.paymobIntentionId=result.id||null;order.paymobOrderId=result.intention_order_id||result.order_id||result.order?.id||null;order.status="gateway_pending";audit("paymob_intention_created",{orderId:order.id});save();
        sendCustomerNotifications(order,"submitted").catch(e=>console.error("Notification error:",e.message));
        const checkoutUrl=`${PAYMOB_BASE}/unifiedcheckout/?publicKey=${encodeURIComponent(process.env.PAYMOB_PUBLIC_KEY)}&clientSecret=${encodeURIComponent(result.client_secret)}`;
        return sendJSON(res,201,{ok:true,orderId:order.id,paymentMethod,status:order.status,checkoutUrl,statusUrl:`/order-status?id=${order.id}`});
      }
      state.orders.unshift(order);audit("order_created",{orderId:order.id,releaseId:r.id,paymentMethod});save();
      sendCustomerNotifications(order,"submitted").catch(e=>console.error("Notification error:",e.message));
      return sendJSON(res,201,{ok:true,orderId:order.id,message:"تم استلام الطلب. سيُتاح رابط التنزيل بعد مراجعة الدفع واعتماد المدير.",statusUrl:`/order-status?id=${order.id}`});
    }
    if(req.method==="POST" && p==="/api/order-status") {
      if(!rateLimit("status:"+(clientKey(req)),12,15*60*1000))return sendJSON(res,429,{error:"محاولات كثيرة. حاول بعد 15 دقيقة."});
      const b=await readBody(req,5000),id=String(b.id||""),phone=String(b.phone||"").replace(/\s/g,"");
      const o=state.orders.find(x=>x.id===id&&x.customerPhone===phone);if(!o)return sendJSON(res,404,{error:"لم نعثر على طلب بهذه البيانات"});
      return sendJSON(res,200,{id:o.id,releaseTitle:o.releaseTitle,amount:o.amount,status:o.status,createdAt:o.createdAt,downloadUrl:o.status==="approved"&&o.downloadToken?`/download/${o.downloadToken}`:null,downloadCount:o.downloadCount||0,paymentMethod:o.paymentMethod||"vodafone_cash"});
    }
    if(req.method==="POST" && p==="/api/paymob/webhook") {
      const b=await readBody(req,100000),obj=b.obj||{},hmac=url.searchParams.get("hmac")||b.hmac||"";
      if(!paymobHmacValid(obj,hmac))return sendJSON(res,401,{error:"توقيع Paymob غير صالح"});
      const transactionId=String(obj.id),orderRef=String(obj.order?.merchant_order_id||obj.payment_key_claims?.extra?.kahraba_order_id||obj.special_reference||"");
      if(!/^\d+$/.test(transactionId))return sendJSON(res,400,{error:"معرّف عملية الدفع غير صالح"});
      const eventKey=sha([transactionId,obj.success,obj.pending,obj.amount_cents,obj.currency,obj.is_refunded,obj.is_voided].join("|"));
      if(state.paymobEvents.includes(eventKey))return sendJSON(res,200,{ok:true,duplicate:true});
      const o=state.orders.find(x=>x.paymentMethod==="paymob"&&(x.id===orderRef||(x.paymobOrderId&&String(x.paymobOrderId)===String(obj.order?.id))));
      if(!o)return sendJSON(res,404,{error:"الطلب المرتبط بالعملية غير موجود"});
      state.paymobEvents.push(eventKey);state.paymobEvents=state.paymobEvents.slice(-5000);
      const paid= Number(obj.integration_id)===Number(process.env.PAYMOB_INTEGRATION_ID) && obj.success===true && obj.pending===false && obj.currency==="EGP" && Number(obj.amount_cents)===o.amount*100 && obj.is_refunded!==true && obj.is_voided!==true && obj.is_auth!==true;
      if(obj.is_refunded===true||obj.is_voided===true) {
        o.paymentReversed=true;o.paymentReversedAt=now();o.gatewayTransactionId=transactionId;
        if(o.status!=="downloaded"){o.status="gateway_reversed";o.downloadToken=null;delete o.tokenExpires;}
        audit("paymob_payment_reversed",{orderId:o.id,transactionId,refunded:obj.is_refunded===true,voided:obj.is_voided===true});save();
      } else if(paid&&o.status==="gateway_pending") {
        o.status="gateway_paid_pending_admin";o.gatewayTransactionId=transactionId;o.gatewayPaidAt=now();audit("paymob_payment_confirmed_waiting_admin",{orderId:o.id,transactionId});save();sendCustomerNotifications(o,"gateway_paid").catch(e=>console.error("Notification error:",e.message));
      } else {
        if(obj.pending===false&&o.status==="gateway_pending"){o.status="gateway_failed";o.gatewayFailureAt=now();}
        audit("paymob_callback_recorded",{orderId:o.id,transactionId,success:!!obj.success});save();
      }
      return sendJSON(res,200,{ok:true,awaitingAdminApproval:o.status==="gateway_paid_pending_admin"});
    }
    if(req.method==="GET" && p.startsWith("/download/")) {
      const token=p.split("/")[2],o=state.orders.find(x=>x.downloadToken===token&&x.status==="approved"&&x.tokenExpires>Date.now());
      if(!o)return sendJSON(res,403,{error:"رابط التنزيل غير صالح أو انتهت صلاحيته"});
      if((o.downloadCount||0)>=1)return sendJSON(res,403,{error:"تم استخدام رابط التنزيل بالفعل. تواصل مع الإدارة عند وجود مشكلة."});
      const r=state.releases.find(x=>x.id===o.releaseId);if(!r||!r.filePath)return sendJSON(res,404,{error:"ملف الإصدار غير موجود"});
      const resolved=path.resolve(r.filePath);
      if(!resolved.startsWith(FILE_DIR+path.sep)||!fs.existsSync(resolved)||!fs.statSync(resolved).isFile())return sendJSON(res,404,{error:"ملف الإصدار غير موجود أو مساره غير آمن"});
      if(r.sha256){const actual=crypto.createHash("sha256").update(fs.readFileSync(resolved)).digest("hex");if(!safeEqual(actual,r.sha256))return sendJSON(res,409,{error:"تم اكتشاف اختلاف في سلامة الملف. تواصل مع الإدارة."});}
      // Reserve the token before streaming to prevent parallel requests from consuming it twice.
      o.status="download_in_progress";o.downloadStartedAt=now();activeDownloadIds.add(o.id);await save();
      if(pgLastError){activeDownloadIds.delete(o.id);o.status="approved";delete o.downloadStartedAt;save();return sendJSON(res,503,{error:"تعذر حفظ حالة التنزيل. حاول مرة أخرى."});}
      res.writeHead(200,{...securityHeaders(),"Content-Type":MIME[path.extname(r.filePath).toLowerCase()]||"application/octet-stream","Content-Disposition":`attachment; filename*=UTF-8''${encodeURIComponent(r.fileName||path.basename(r.filePath))}`,"X-Content-Type-Options":"nosniff","Cache-Control":"private, no-store"});
      const stream=fs.createReadStream(resolved);let settled=false;
      const restore=()=>{if(settled)return;settled=true;activeDownloadIds.delete(o.id);o.status="approved";delete o.downloadStartedAt;save();};
      stream.on("error",()=>{restore();if(!res.headersSent)sendJSON(res,500,{error:"تعذر قراءة الملف"});else res.destroy();});
      res.on("close",()=>{if(!res.writableFinished)restore();});
      res.on("finish",()=>{if(settled)return;settled=true;activeDownloadIds.delete(o.id);o.downloadCount=(o.downloadCount||0)+1;o.downloadedAt=now();o.status="downloaded";r.downloads=(r.downloads||0)+1;audit("download_completed",{orderId:o.id,releaseId:r.id});save();});
      return stream.pipe(res);
    }
    return sendJSON(res,404,{error:"المسار غير موجود"});
  } catch(e) {
    console.error(e);const status=Number.isInteger(e.status)?e.status:500;return sendJSON(res,status,{error:status>=500?"حدث خطأ داخلي. حاول لاحقاً.":(e.message||"طلب غير صالح")});
  }
});
// Local rolling snapshots protect against accidental JSON corruption; configure off-site backups before launch.
setInterval(()=>{try{backupDatabase();}catch(e){console.error("Backup failed:",e.message);}},6*60*60*1000).unref();
try { backupDatabase(); } catch(e) { console.error("Initial backup failed:",e.message); }
app.requestTimeout=120000; app.headersTimeout=125000; app.keepAliveTimeout=5000;
(async()=>{
  try {
    const database=await initializePostgres();
    console.log(`Kahraba Masr v${APP_VERSION} storage=${database.type}`);
    app.listen(PORT,HOST,()=>console.log(`Kahraba Masr v${APP_VERSION} running on ${HOST}:${PORT}; data=${DATA_DIR}`));
  } catch(error) {
    console.error("Startup blocked: database initialization failed:",error.message);
    process.exitCode=1;
    if(pgLockClient) pgLockClient.release();
    if(pgPool) await pgPool.end().catch(()=>{});
  }
})();
