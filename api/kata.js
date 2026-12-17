// OPAL: game "Jalinan Kata" (Indonesia dan English) — progres per pemain, peringkat, dan laporan kata. Tidak ada data pelanggan.
// Penyimpanan: Redis (Upstash) yang sama dengan db.js / voice.js / hadir.js.
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const HK = 'opal:kata:p', OK = 'opal:kata:ok';
const NL = 300, PER = 30, NEED = 25;
const MAXP = 2000, MAXOK = 500, RAPAT = 3;
const DENY_EN = /(fuck|shit|cunt|bitch|dick|cock|pussy|slut|whore|nigg|fag|rape|nazi|porn|sex|damn|bastard|asshole|piss|crap|kill|suicide)/;
const DENY = /(anjing|bangsat|kontol|memek|ngentot|jancok|asu$|bajingan|brengsek|kampret|goblok|tolol|bodoh|bego|setan|iblis|babi|bangkai|sial$|judi|narkoba|sex|porn)/;
const OKFORM = (w, lg) => lg === 'en'
  ? w.length >= 4 && /[aeiouy]/.test(w) && !/[^aeiouy]{5,}/.test(w) && !/(.)\1\1/.test(w) && !DENY_EN.test(w)
  : w.length >= 4 && /[aeiou]/.test(w) && !/[^aeiou]{4,}/.test(w) && !/(.)\1\1/.test(w) && !DENY.test(w);
const okKey = lg => lg === 'en' ? OK + ':en' : OK;
const MAXF = 3, INTV = 30 * 60000;
// petunjuk gratis: jam server yang menentukan, supaya tidak bisa diubah dari perangkat.
function accr(fh, ft, now) {
  if (fh == null) return { fh: 2, ft: now };
  fh = +fh || 0; ft = +ft || now; if (ft > now) ft = now;
  if (fh >= MAXF) return { fh: MAXF, ft: now };
  const k = Math.floor((now - ft) / INTV);
  if (k > 0) { fh = Math.min(MAXF, fh + k); ft += k * INTV; if (fh >= MAXF) ft = now; }
  return { fh, ft };
}
const day = () => Math.floor(Date.now() / 86400000);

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
const nkey = n => clean(n, 60).toLowerCase().replace(/[^a-z0-9]/g, '');
const WORD = /^[a-z]{3,10}$/;
const digits = p => { p = String(p || '').replace(/[^0-3]/g, '').slice(0, NL); return p + '0'.repeat(NL - p.length); };
const sum = p => { let s = 0, l = 0; for (const ch of p) { const v = +ch; s += v; if (v > 0) l++; } return { s, l }; };

// batas per nama per hari. Mengembalikan true jika masih boleh.
async function limit(name, key, max, ttl) {
  const k = 'opal:kata:rl:' + key + ':' + name + ':' + (ttl > 3600 ? day() : Math.floor(Date.now() / 3600000));
  const [n] = await pipe([['INCR', k], ['EXPIRE', k, ttl]]);
  return n <= max;
}
// hanya terima bintang untuk level yang memang sudah terbuka (urut), supaya skor tidak bisa dilompati.
function sequential(a, c, allow) {
  const m = a.split('').map(Number);
  let used = 0;
  const done = w => { let n = 0; for (let i = w * PER; i < (w + 1) * PER; i++) if (m[i] > 0) n++; return n; };
  for (let i = 0; i < NL; i++) {
    const w = Math.floor(i / PER), li = i % PER, v = +c[i];
    if (v <= m[i]) continue;
    const open = li > 0 ? m[i - 1] > 0 : (w === 0 || done(w - 1) >= NEED);
    if (!open) continue;
    if (used + (v - m[i]) > allow) continue;
    used += v - m[i]; m[i] = v;
  }
  return m.join('');
}

module.exports = async function handler(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) { res.status(503).json({ error: 'storage-belum-diatur' }); return; }
  try {
    if (req.method === 'GET') {
      const q = req.query || {};
      if (q.aksi === 'top') {
        const [h] = await pipe([['HGETALL', HK]]);
        const top = [];
        for (let i = 0; i < (h || []).length; i += 2) { const o = pj(h[i + 1]); if (o) top.push({ n: o.n, d: o.d || o.n, s: o.s || 0, l: o.l || 0 }); }
        top.sort((a, b) => b.s - a.s || b.l - a.l);
        res.status(200).json({ top: top.slice(0, 100) });
        return;
      }
      if (q.aksi === 'ambil') {
        const k = nkey(q.n);
        if (!k) { res.status(400).json({ error: 'nama' }); return; }
        const [v] = await pipe([['HGET', HK, k]]);
        const o = pj(v);
        if (o) { const nw = Date.now(), a2 = accr(o.fh != null ? o.fh : null, o.ft, nw); res.status(200).json({ p: o.p, q: o.q || '', c: o.c || 0, fh: a2.fh, fe: nw - a2.ft }); }
        else res.status(200).json({ p: '', q: '', c: 0, fh: null });
        return;
      }
      if (q.aksi === 'ok') { const [m] = await pipe([['SMEMBERS', okKey(q.lg === 'en' ? 'en' : 'id')]]); res.status(200).json({ ok: m || [] }); return; }
      res.status(400).json({ error: 'aksi' });
      return;
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? pj(req.body) : req.body;
      if (!b) { res.status(400).json({ error: 'data' }); return; }
      if (b.aksi === 'simpan') {
        const n = clean(b.n, 60), k = nkey(n);
        if (!k || (b.r !== 'agent' && b.r !== 'admin')) { res.status(400).json({ error: 'data' }); return; }
        if (!(await limit(k, 'simpan', 90, 3600))) { res.status(429).json({ error: 'terlalu-sering' }); return; }
        const [old, cnt] = await pipe([['HGET', HK, k], ['HLEN', HK]]);
        const o = pj(old);
        if (!o && cnt >= MAXP) { res.status(429).json({ error: 'penuh' }); return; }
        const a = digits(o && o.p), c = digits(b.p), a2 = digits(o && o.q), c2 = digits(b.q);
        // pemain baru boleh membawa sampai 240 bintang sekaligus, sisanya menyusul seiring waktu.
        const secs = o && o.t ? Math.max(0, (Date.now() - o.t) / 1000) : 1e9;
        const allow = o ? Math.min(900, 24 + Math.floor(secs / 15)) : 240;
        const m = sequential(a, c, allow), m2 = sequential(a2, c2, allow);
        const t1 = sum(m), t2 = sum(m2), t = { s: t1.s + t2.s, l: t1.l + t2.l };
        const now = Date.now(), s0 = accr(o && o.fh != null ? o.fh : null, o && o.ft, now);
        let nf = s0.fh;
        if (b.fh != null) nf = Math.max(0, Math.min(s0.fh, Math.floor(+b.fh) || 0));
        const nft = (nf < s0.fh && s0.fh >= MAXF) ? now : s0.ft;
        const row = { n, d: clean(b.d, 30) || n, r: b.r, s: t.s, l: t.l, c: Math.max((o && +o.c) || 0, Math.min(+b.c || 0, 99999)), fh: nf, ft: nft, p: m, q: m2, t: (m !== a || m2 !== a2 || !o || !o.t) ? Date.now() : o.t };
        await pipe([['HSET', HK, k, JSON.stringify(row)]]);
        res.status(200).json({ ok: 1, s: row.s, l: row.l, fh: nf, fe: now - nft });
        return;
      }
      const w = String(b.w || '').toLowerCase();
      if (!WORD.test(w)) { res.status(400).json({ error: 'kata' }); return; }
      if (b.aksi === 'lapor') {
        // diterima otomatis setelah RAPAT pelapor berbeda; tidak ada layar moderasi.
        const k = nkey(b.n) || 'anon';
        const lg = b.lg === 'en' ? 'en' : 'id', OKS = okKey(lg);
        if (!OKFORM(w, lg) || !(await limit(k, 'lapor', 15, 86400))) { res.status(429).json({ error: 'terlalu-sering' }); return; }
        const rk = 'opal:kata:rp:' + lg + ':' + w;
        const [inOk, , cnt] = await pipe([['SISMEMBER', OKS, w], ['SADD', rk, k], ['SCARD', rk], ['EXPIRE', rk, 2592000]]).then(r => [r[0], r[1], r[2]]);
        if (!inOk && cnt >= RAPAT) {
          const [n] = await pipe([['SCARD', OKS]]);
          if (n < MAXOK) await pipe([['SADD', OKS, w], ['DEL', rk]]);
        }
        res.status(200).json({ ok: 1 });
        return;
      }
      res.status(400).json({ error: 'aksi' });
      return;
    }
    res.status(405).json({ error: 'metode' });
  } catch (e) { res.status(500).json({ error: 'gagal' }); }
};
