// OPAL: papan peringkat game Stack (Vercel Function + Upstash Redis lewat REST), memakai penyimpanan yang sama dengan db.js.
// Satu skor tertinggi per nama, disimpan di sorted set "opal:stack". Tanpa dependensi tambahan.
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const KEY = 'opal:stack';

async function pipe(cmds) {
  const r = await fetch(RURL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const pj = s => { try { return JSON.parse(s); } catch (e) { return null; } };

module.exports = async function handler(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) { res.status(503).json({ error: 'storage-belum-diatur' }); return; }
  try {
    if (req.method === 'GET') {
      const [a] = await pipe([['ZREVRANGE', KEY, 0, 9, 'WITHSCORES']]);
      const out = [];
      for (let i = 0; i < (a || []).length; i += 2) out.push({ n: String(a[i]), s: Number(a[i + 1]) || 0 });
      res.status(200).json(out);
      return;
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? pj(req.body) : req.body;
      if (!b || typeof b !== 'object') { res.status(400).json({ error: 'body-tidak-valid' }); return; }
      const nama = String(b.nama || '').trim().toUpperCase().replace(/\s+/g, ' ');
      const skor = Math.floor(Number(b.skor));
      if (!/^[A-Z0-9 .'\-]{2,60}$/.test(nama) || !(skor >= 1 && skor <= 5000)) { res.status(400).json({ error: 'data-tidak-valid' }); return; }
      // GT: hanya naik bila skor baru lebih tinggi dari skor lama nama tersebut
      await pipe([['ZADD', KEY, 'GT', skor, nama]]);
      res.status(200).json({ ok: true });
      return;
    }
    res.status(405).json({ error: 'metode-tidak-didukung' });
  } catch (e) {
    res.status(500).json({ error: 'server', msg: String(e && e.message || e).slice(0, 120) });
  }
};
