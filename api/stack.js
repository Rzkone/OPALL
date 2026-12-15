// OPAL: game Stack — papan peringkat + duel (Vercel Function + Upstash Redis lewat REST), memakai penyimpanan yang sama dengan db.js.
// Peringkat: sorted set "opal:stack" (satu skor tertinggi per nama).
// Duel: kehadiran "opal:sp:on", undangan "opal:sp:inv:<nama>" (kedaluwarsa 25 dtk), pertandingan hash "opal:sp:m:<id>" (kedaluwarsa 15 menit).
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const KEY = 'opal:stack', KB = 'opal:stack:kb', ROLE = 'opal:sp:role', TDK = 'opal:td';
// game: 'sp' = Stack (bawaan), 'td' = Type Duel. Presensi, undangan, dan pertandingan dipisah per game.
const gOf = x => (String((x && x.g) || '') === 'td' ? 'td' : 'sp');
const NAMA = /^[A-Z0-9 .'\-]{2,60}$/;

async function pipe(cmds) {
  const r = await fetch(RURL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const pj = s => { try { return JSON.parse(s); } catch (e) { return null; } };
const norm = s => String(s || '').trim().toUpperCase().replace(/\s+/g, ' ');
const mkg = (g, id) => 'opal:' + g + ':m:' + id;
const toObj = a => { const o = {}; for (let i = 0; i < (a || []).length; i += 2) o[a[i]] = a[i + 1]; return o; };

module.exports = async function handler(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) { res.status(503).json({ error: 'storage-belum-diatur' }); return; }
  try {
    const now = Date.now();
    if (req.method === 'GET') {
      const q = req.query || {};
      if (q.aksi === 'duel') {
        const id = String(q.id || '').replace(/[^a-z0-9]/g, '').slice(0, 20);
        if (!id) { res.status(400).json({ error: 'id' }); return; }
        const [h] = await pipe([['HGETALL', mkg(gOf(q), id)]]);
        res.status(200).json({ now, m: toObj(h) });
        return;
      }
      if (q.aksi === 'tdrank') { // peringkat WPM Type Duel (mode Single)
        const [a] = await pipe([['ZREVRANGE', TDK, 0, 9, 'WITHSCORES']]);
        const out = [];
        for (let i = 0; i < (a || []).length; i += 2) out.push({ n: String(a[i]), s: Number(a[i + 1]) || 0 });
        res.status(200).json(out);
        return;
      }
      if (q.aksi === 'tdwins') { // papan menang/kalah duel Type Duel
        const [w, l] = await pipe([['HGETALL', 'opal:td:w'], ['HGETALL', 'opal:td:l']]);
        const W = toObj(w), L = toObj(l), names = new Set([...Object.keys(W), ...Object.keys(L)]);
        const out = [...names].map(n => ({ n, w: Number(W[n]) || 0, l: Number(L[n]) || 0 })).sort((a, b) => b.w - a.w || a.l - b.l).slice(0, 10);
        res.status(200).json(out);
        return;
      }
      if (q.aksi === 'kombo') { // kombo PERFECT terbaik (5 teratas)
        const [a] = await pipe([['ZREVRANGE', KB, 0, 4, 'WITHSCORES']]);
        const out = [];
        for (let i = 0; i < (a || []).length; i += 2) out.push({ n: String(a[i]), s: Number(a[i + 1]) || 0 });
        res.status(200).json(out);
        return;
      }
      const [a] = await pipe([['ZREVRANGE', KEY, 0, 9, 'WITHSCORES']]);
      const out = [];
      for (let i = 0; i < (a || []).length; i += 2) out.push({ n: String(a[i]), s: Number(a[i + 1]) || 0 });
      if (out.length) {
        const ks = await pipe(out.map(o => ['ZSCORE', KB, o.n]));
        out.forEach((o, i) => { o.k = Number(ks[i]) || 0; });
      }
      res.status(200).json(out);
      return;
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? pj(req.body) : req.body;
      if (!b || typeof b !== 'object') { res.status(400).json({ error: 'body-tidak-valid' }); return; }
      const nama = norm(b.nama);
      if (!NAMA.test(nama)) { res.status(400).json({ error: 'data-tidak-valid' }); return; }
      const aksi = String(b.aksi || '');
      const G = gOf(b), P = 'opal:' + G + ':', ON = P + 'on', mk = id => mkg(G, id);
      if (aksi === 'tdw') { // skor Single Type Duel: WPM bersih
        const wpm = Math.floor(Number(b.wpm)), dur = Number(b.durasi);
        if (!(wpm >= 1 && wpm <= 220) || !(dur >= 55 && dur <= 70)) { res.status(400).json({ error: 'data-tidak-valid' }); return; }
        const [cd] = await pipe([['SET', 'opal:td:cd:' + nama, '1', 'NX', 'EX', 30]]);
        if (!cd) { res.status(429).json({ error: 'terlalu-cepat' }); return; }
        await pipe([['ZADD', TDK, 'GT', wpm, nama]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (!aksi) { // skor biasa
        const skor = Math.floor(Number(b.skor));
        if (!(skor >= 1 && skor <= 2000)) { res.status(400).json({ error: 'data-tidak-valid' }); return; }
        // Masuk akal: satu lapis butuh sekitar 0,6 detik, jadi skor tidak boleh jauh melebihi lama bermain.
        const dur = Number(b.durasi);
        if (!(dur >= 0) || skor > dur * 1.6 + 3) { res.status(400).json({ error: 'skor-tidak-wajar' }); return; }
        const [cd] = await pipe([['SET', 'opal:sp:cd:' + nama, '1', 'NX', 'EX', 4]]);
        if (!cd) { res.status(429).json({ error: 'terlalu-cepat' }); return; }
        const kombo = Math.floor(Number(b.kombo));
        const cmds = [['ZADD', KEY, 'GT', skor, nama]]; // GT: hanya naik
        if (kombo >= 1 && kombo <= skor) cmds.push(['ZADD', KB, 'GT', kombo, nama]);
        await pipe(cmds);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'hadir') { // detak kehadiran + daftar yang online + undangan untuk saya
        const peran = b.peran === 'Admin' ? 'Admin' : 'Agent';
        const [, , , on, inv] = await pipe([['ZADD', ON, now, nama], ['HSET', ROLE, nama, peran], ['ZREMRANGEBYSCORE', ON, 0, now - 60000], ['ZRANGEBYSCORE', ON, now - 9000, '+inf'], ['GET', P + 'inv:' + nama]]);
        const names = (on || []).filter(x => x !== nama).slice(0, 60);
        let roles = [];
        if (names.length) [roles] = await pipe([['HMGET', ROLE, ...names]]);
        res.status(200).json({ now, online: names.map((n, i) => ({ n, r: roles[i] || 'Agent' })), inv: pj(inv) });
        return;
      }
      if (aksi === 'tantang') {
        const lawan = norm(b.lawan);
        if (!NAMA.test(lawan) || lawan === nama) { res.status(400).json({ error: 'lawan' }); return; }
        // Saling menantang: bila lawan sudah menantang saya lebih dulu, langsung gabung ke duelnya (tanpa menunggu).
        const [ie] = await pipe([['GET', P + 'inv:' + nama]]);
        const iv = pj(ie);
        if (iv && iv.id && iv.dari === lawan) {
          const [hh] = await pipe([['HGETALL', mk(String(iv.id))]]);
          const mm = toObj(hh);
          if (mm.a === lawan && mm.b === nama && mm.st === 'wait') {
            await pipe([['HSET', mk(String(iv.id)), 'st', 'play', 'start', now + 4000, 'pa', now, 'pb', now], ['DEL', P + 'inv:' + nama]]);
            res.status(200).json({ now, id: String(iv.id), joined: 1, start: now + 4000 });
            return;
          }
        }
        const id = Math.random().toString(36).slice(2, 10);
        const peran = b.peran === 'Admin' ? 'Admin' : 'Agent';
        await pipe([
          ['SET', P + 'inv:' + lawan, JSON.stringify({ id, dari: nama, peran }), 'EX', 25],
          ['HSET', mk(id), 'a', nama, 'b', lawan, 'st', 'wait', 'sa', 0, 'sb', 0, 'da', 0, 'db', 0, 'pa', now, 'pb', now, 't', now],
          ['EXPIRE', mk(id), 900]
        ]);
        res.status(200).json({ now, id });
        return;
      }
      const id = String(b.id || '').replace(/[^a-z0-9]/g, '').slice(0, 20);
      if (!id) { res.status(400).json({ error: 'id' }); return; }
      const [h] = await pipe([['HGETALL', mk(id)]]);
      const m = toObj(h);
      if (!m.a) { res.status(404).json({ error: 'tidak-ada' }); return; }
      const sisi = m.a === nama ? 'a' : m.b === nama ? 'b' : '';
      if (!sisi) { res.status(403).json({ error: 'bukan-peserta' }); return; }
      if (aksi === 'jawab') {
        if (sisi !== 'b' || m.st !== 'wait') { res.status(409).json({ error: 'tidak-bisa' }); return; }
        const ok = !!b.ok;
        await pipe([['HSET', mk(id), 'st', ok ? 'play' : 'tolak', 'start', now + 4000, 'pa', now, 'pb', now], ['DEL', P + 'inv:' + nama]]);
        res.status(200).json({ now, ok, start: now + 4000 });
        return;
      }
      if (aksi === 'skor') {
        const skor = Math.max(0, Math.min(5000, Math.floor(Number(b.skor)) || 0));
        await pipe([['HSET', mk(id), 's' + sisi, skor, 'd' + sisi, b.selesai ? 1 : 0, 'p' + sisi, now]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'ev') { // kejadian blok untuk tampilan lawan (maks 8 terakhir)
        const es = String(b.e || '');
        const arr = es.length <= 2000 ? pj(es) : null;
        if (!Array.isArray(arr) || arr.length > 12) { res.status(400).json({ error: 'ev' }); return; }
        await pipe([['HSET', mk(id), 'e' + sisi, es, 'p' + sisi, now]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'tds') { // keadaan Type Duel (HP, kerusakan terkirim, kejadian skill), maks 1500 karakter
        const es = String(b.x || '');
        const o = es.length <= 1500 ? pj(es) : null;
        if (!o || typeof o !== 'object') { res.status(400).json({ error: 'x' }); return; }
        await pipe([['HSET', mk(id), 'x' + sisi, es, 'p' + sisi, now]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'tdm') { // hasil duel Type Duel: dicatat sekali per pemain per duel
        const r = String(b.r || '');
        if (!['w', 'l', 'd'].includes(r) || m.st !== 'play') { res.status(400).json({ error: 'x' }); return; }
        const [first] = await pipe([['SET', 'opal:td:r:' + id + ':' + nama, '1', 'NX', 'EX', 86400]]);
        if (first && r !== 'd') await pipe([['HINCRBY', r === 'w' ? 'opal:td:w' : 'opal:td:l', nama, 1]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'menyerah') { // keluar di tengah duel = kalah
        await pipe([['HSET', mk(id), 'f' + sisi, 1, 'd' + sisi, 1, 'p' + sisi, now]]);
        res.status(200).json({ ok: true });
        return;
      }
      if (aksi === 'batal') {
        await pipe([['HSET', mk(id), 'st', m.st === 'play' ? m.st : 'batal'], ['DEL', P + 'inv:' + m.b]]);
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
