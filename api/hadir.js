// OPAL: daftar siapa yang sedang online (Agent dan Admin). Hanya nama tampilan dan jam; tidak ada data pelanggan.
// Penyimpanan: Redis (Upstash) yang sama dengan db.js / voice.js. Dianggap online bila sinyal terakhir kurang dari 3 menit.
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const WIN = 180000;
const ZK = 'opal:hd:z', HK = 'opal:hd:last';

async function pipe(cmds) {
  const r = await fetch(RURL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const pj = s => { try { return JSON.parse(s); } catch (e) { return null; } };
const clean = (s, n) => String(s || '').replace(/[\u0000-\u001f<>"]/g, '').trim().slice(0, n);

async function snapshot(now) {
  const [, z, h] = await pipe([['ZREMRANGEBYSCORE', ZK, '-inf', String(now - WIN)], ['ZRANGE', ZK, '0', '-1', 'WITHSCORES'], ['HGETALL', HK]]);
  const on = [];
  for (let i = 0; i < (z || []).length; i += 2) { const m = pj(z[i]); if (m && m.r && m.n) on.push({ r: m.r, n: m.n, d: m.d || m.n, t: Number(z[i + 1]) }); }
  const last = {};
  for (let i = 0; i < (h || []).length; i += 2) last[h[i]] = Number(h[i + 1]);
  return { on, last };
}

module.exports = async function handler(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) { res.status(503).json({ error: 'storage-belum-diatur' }); return; }
  try {
    const now = Date.now();
    if (req.method === 'GET') { res.status(200).json(await snapshot(now)); return; }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? pj(req.body) : req.body;
      const r = b && b.r, n = clean(b && b.n, 60), d = clean(b && b.d, 30) || n;
      if ((r !== 'agent' && r !== 'admin') || !n) { res.status(400).json({ error: 'data' }); return; }
      const mem = JSON.stringify({ r, n, d });
      if (b.aksi === 'off') await pipe([['ZREM', ZK, mem], ['HSET', HK, r + '|' + n, String(now)]]);
      else await pipe([['ZADD', ZK, String(now), mem], ['HSET', HK, r + '|' + n, String(now)]]);
      res.status(200).json(await snapshot(now));
      return;
    }
    res.status(405).json({ error: 'metode' });
  } catch (e) { res.status(500).json({ error: 'gagal' }); }
};
