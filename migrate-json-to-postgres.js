'use strict';
const fs = require('node:fs');
const path = require('node:path');

const source = path.resolve(process.env.DB_FILE || path.join(process.env.DATA_DIR || path.join(__dirname, 'data'), 'db.json'));
const schemaFile = path.join(__dirname, 'db', 'postgres-schema.sql');

function requiredArray(state, key) {
  if (!Array.isArray(state[key])) throw new Error(`حقل ${key} مفقود أو ليس قائمة صالحة في ملف JSON`);
  return state[key];
}
function parseState() {
  if (!fs.existsSync(source)) throw new Error(`لم يتم العثور على قاعدة JSON: ${source}`);
  const state = JSON.parse(fs.readFileSync(source, 'utf8'));
  if (!state || typeof state !== 'object' || Array.isArray(state)) throw new Error('بنية ملف JSON غير صالحة');
  for (const key of ['releases', 'orders', 'expenses', 'partners', 'audit', 'paymobEvents']) requiredArray(state, key);
  if (!state.settings || typeof state.settings !== 'object' || Array.isArray(state.settings)) throw new Error('إعدادات النظام غير صالحة');
  for (const item of [...state.releases, ...state.orders, ...state.expenses, ...state.audit]) {
    if (!item || typeof item.id !== 'string' || !item.id) throw new Error('يوجد سجل بلا معرّف ثابت؛ أوقف الترحيل حفاظاً على البيانات');
  }
  return state;
}
function json(value) { return JSON.stringify(value ?? null); }
async function main() {
  if (!process.env.DATABASE_URL) throw new Error('اضبط DATABASE_URL على اتصال PostgreSQL قبل تشغيل الترحيل');
  let pg;
  try { pg = require('pg'); } catch { throw new Error('حزمة pg غير مثبتة. نفّذ npm install أولاً'); }
  const state = parseState();
  const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, ssl: process.env.PGSSL === 'false' ? false : { rejectUnauthorized: process.env.PGSSL_REJECT_UNAUTHORIZED !== 'false' }, max: 2, connectionTimeoutMillis: 10000, idleTimeoutMillis: 10000 });
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(fs.readFileSync(schemaFile, 'utf8'));
    const existing = await client.query(`SELECT 1 FROM km_app_state WHERE state_key='application'`);
    if (existing.rowCount) throw new Error('توجد بالفعل حالة application في PostgreSQL؛ أوقف الترحيل حتى لا تستبدل بيانات قاعدة قائمة. استخدم قاعدة فارغة أو نفّذ خطة دمج ومراجعة منفصلة.');
    await client.query(`INSERT INTO km_schema_migrations(version) VALUES ($1) ON CONFLICT (version) DO NOTHING`, ['001_json_import']);
    // The live application reads one complete state document from this exact key.
    // Importing settings under a separate key would silently start the app with empty data.
    await client.query(`INSERT INTO km_app_state(state_key,payload) VALUES ('application',$1::jsonb)`, [json(state)]);
    for (const r of state.releases) await client.query(
      `INSERT INTO km_releases(id,title,status,payload) VALUES($1,$2,$3,$4::jsonb) ON CONFLICT(id) DO UPDATE SET title=EXCLUDED.title,status=EXCLUDED.status,payload=EXCLUDED.payload,updated_at=NOW()`,
      [r.id, String(r.title || ''), r.status || null, json(r)]);
    for (const o of state.orders) await client.query(
      `INSERT INTO km_orders(id,release_id,status,payment_method,payment_reference,amount_egp,created_at,payload) VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb) ON CONFLICT(id) DO UPDATE SET release_id=EXCLUDED.release_id,status=EXCLUDED.status,payment_method=EXCLUDED.payment_method,payment_reference=EXCLUDED.payment_reference,amount_egp=EXCLUDED.amount_egp,created_at=EXCLUDED.created_at,payload=EXCLUDED.payload,updated_at=NOW()`,
      [o.id, o.releaseId || null, String(o.status || 'unknown'), o.paymentMethod || null, o.paymentReference || null, Number(o.amount || 0), o.createdAt ? new Date(o.createdAt) : null, json(o)]);
    for (const e of state.expenses) await client.query(
      `INSERT INTO km_expenses(id,amount,currency,expense_date,payload) VALUES($1,$2,$3,$4,$5::jsonb) ON CONFLICT(id) DO UPDATE SET amount=EXCLUDED.amount,currency=EXCLUDED.currency,expense_date=EXCLUDED.expense_date,payload=EXCLUDED.payload,updated_at=NOW()`,
      [e.id, Number(e.amount || 0), e.currency === 'USD' ? 'USD' : 'EGP', e.date || null, json(e)]);
    await client.query('DELETE FROM km_partners');
    for (const p of state.partners) await client.query(`INSERT INTO km_partners(name,share_percent,payload) VALUES($1,$2,$3::jsonb)`, [String(p.name || ''), Number(p.share || 0), json(p)]);
    for (const a of state.audit) await client.query(
      `INSERT INTO km_audit_events(id,action,occurred_at,payload) VALUES($1,$2,$3,$4::jsonb) ON CONFLICT(id) DO NOTHING`,
      [a.id, String(a.action || 'unknown'), a.at ? new Date(a.at) : null, json(a)]);
    for (const ev of state.paymobEvents) {
      const key = String(ev.eventKey || ev.id || require('node:crypto').createHash('sha256').update(json(ev)).digest('hex'));
      await client.query(`INSERT INTO km_paymob_events(event_key,payload) VALUES($1,$2::jsonb) ON CONFLICT(event_key) DO NOTHING`, [key, json(ev)]);
    }
    const verify = await client.query(`SELECT payload FROM km_app_state WHERE state_key='application'`);
    const imported = verify.rows[0]?.payload;
    if (!imported || ['releases','orders','expenses','partners','audit','paymobEvents'].some(k => !Array.isArray(imported[k])) ||
        ['releases','orders','expenses','partners','audit','paymobEvents'].some(k => imported[k].length !== state[k].length)) {
      throw new Error('فشل التحقق من أعداد السجلات بعد الكتابة؛ سيتم التراجع عن المعاملة.');
    }
    await client.query('COMMIT');
    console.log(JSON.stringify({ ok: true, source, applicationState: 'verified', releases: state.releases.length, orders: state.orders.length, expenses: state.expenses.length, partners: state.partners.length, auditEvents: state.audit.length, paymobEvents: state.paymobEvents.length, note: 'تم نسخ الحالة الكاملة إلى المفتاح الذي يقرأه التطبيق والتحقق من أعداد السجلات. احتفظ بملف JSON والنسخ الاحتياطية حتى اختبار التشغيل الفعلي.' }, null, 2));
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally { client.release(); await pool.end(); }
}
main().catch(error => { console.error('فشل ترحيل PostgreSQL:', error.message); process.exitCode = 1; });
