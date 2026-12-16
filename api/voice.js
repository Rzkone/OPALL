// OPAL: suara panggilan On-Duty (WebRTC) — hanya "sinyal" (offer/answer SDP). Suara tidak lewat server dan tidak direkam.
// Penyimpanan: Redis (Upstash) yang sama dengan db.js / stack.js. Kunci kedaluwarsa 10 menit.
// Opsional (untuk jaringan yang memblokir sambungan langsung): isi env VC_TURN_URLS (pisah koma), VC_TURN_USER, VC_TURN_CRED.
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 600;
const ID = /^[a-z0-9]{4,24}$/;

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
      const q = req.query || {};
      if (q.aksi === 'cfg') {
        const ice = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }];
        const urls = String(process.env.VC_TURN_URLS || '').split(',').map(s => s.trim()).filter(Boolean);
        if (urls.length && process.env.VC_TURN_USER && process.env.VC_TURN_CRED) ice.push({ urls, username: process.env.VC_TURN_USER, credential: process.env.VC_TURN_CRED });
        res.status(200).json({ ice });
        return;
      }
      const id = String(q.id || '');
      if (!ID.test(id)) { res.status(400).json({ error: 'id' }); return; }
      const [o, a, e] = await pipe([['GET', 'opal:vc:o:' + id], ['GET', 'opal:vc:a:' + id], ['GET', 'opal:vc:e:' + id]]);
      res.status(200).json({ o: o || '', a: a || '', e: e ? 1 : 0 });
      return;
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? pj(req.body) : req.body;
      if (!b || typeof b !== 'object') { res.status(400).json({ error: 'body-tidak-valid' }); return; }
      const id = String(b.id || ''), aksi = String(b.aksi || '');
      if (!ID.test(id)) { res.status(400).json({ error: 'id' }); return; }
      if (aksi === 'e') {
        await pipe([['SET', 'opal:vc:e:' + id, '1', 'EX', TTL]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'o' || aksi === 'a') {
        const sdp = String(b.sdp || '');
        if (sdp.length < 20 || sdp.length > 16000 || !sdp.startsWith('v=0')) { res.status(400).json({ error: 'sdp' }); return; }
        await pipe([['SET', 'opal:vc:' + aksi + ':' + id, sdp, 'EX', TTL]]);
        res.status(200).json({ ok: true });
        return;
      }
      res.status(400).json({ error: 'aksi' });
      return;
    }
    res.status(405).json({ error: 'metode-tidak-didukung' });
  } catch (e) {
    res.status(500).json({ error: 'server', msg: String(e && e.message || e).slice(0, 120) });
  }
};
