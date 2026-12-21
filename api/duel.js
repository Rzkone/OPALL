// OPAL: Word Puzzle Duel (adu kata antar agent, giliran bergantian di papan huruf yang sama).
// Tidak ada data pelanggan. Hanya nama tampilan, kata yang dikirim, dan nilai HP.
// Penyimpanan: Redis (Upstash) yang sama dengan kata.js / db.js / voice.js.
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const ON = 'opal:wd:on';
const MAXHP = 120, TURN_MS = 32000, AFK_TURNS = 3, GONE_MS = 50000, ONLINE_MS = 25000;
const DENY = /(anjing|bangsat|kontol|memek|ngentot|jancok|bajingan|brengsek|kampret|goblok|tolol|bodoh|bego|iblis|babi|bangkai|judi|narkoba|sex|porn|fuck|shit|cunt|bitch|dick|cock|pussy|slut|whore|nigg|fag|rape|nazi)/i;
const VAL = { J: 3, K: 3, V: 3, Z: 3, X: 3, Q: 3, B: 2, D: 2, G: 2, M: 2, P: 2, H: 2, C: 2, W: 2, Y: 2, F: 2 };
const FREQ = {
  id: 'A17 N10 I9 E8 K7 U7 T6 R6 S5 M5 D4 G4 L4 B3 H3 P3 O3 J1 C1 Y1 W1',
  en: 'E12 A9 I8 O8 T7 N7 R7 S6 L5 D4 U4 C3 M3 G3 H3 P3 B2 F2 Y2 W2 K1 V1'
};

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
const dmgOf = w => { let t = 0; for (const c of w) t += VAL[c] || 1; return Math.max(2, Math.round(t * (1 + 0.12 * Math.max(0, w.length - 2)))); };

function makeBoard(lg) {
  const bag = [];
  FREQ[lg === 'en' ? 'en' : 'id'].split(' ').forEach(x => { for (let i = 0; i < +x.slice(1); i++) bag.push(x[0]); });
  for (let tries = 0; tries < 200; tries++) {
    const L = []; for (let i = 0; i < 16; i++) L.push(bag[Math.floor(Math.random() * bag.length)]);
    const v = L.filter(c => 'AIUEO'.includes(c)).length;
    const mx = Math.max(...Object.values(L.reduce((a, c) => (a[c] = (a[c] || 0) + 1, a), {})));
    if (v >= 5 && v <= 8 && mx <= 3) return L.join('');
  }
  return 'BELKRAASTJUNMIPO';
}
const canMake = (w, L) => { const a = L.split(''); for (const c of w) { const i = a.indexOf(c); if (i < 0) return false; a.splice(i, 1); } return true; };

// Memeriksa kemajuan giliran (waktu habis, lawan hilang) setiap ada yang membaca pertandingan.
function tick(m, now) {
  if (m.over) return false;
  let ch = false;
  const opp = 1 - m.tr;
  if (now - m.seen[opp] > GONE_MS && now - m.seen[m.tr] < GONE_MS) { m.over = true; m.win = m.tr; m.why = 'gone'; ch = true; }
  else if (now - m.seen[m.tr] > GONE_MS && now - m.seen[opp] < GONE_MS) { m.over = true; m.win = opp; m.why = 'gone'; ch = true; }
  else if (now - m.ts > TURN_MS) {
    m.to[m.tr]++; m.log.push({ i: m.tr, k: 't' });
    if (m.to[m.tr] >= AFK_TURNS) { m.over = true; m.win = opp; m.why = 'afk'; }
    else { m.tr = opp; m.ts = now; }
    ch = true;
  }
  if (ch) m.ver++;
  return ch;
}
const pub = (m, me) => ({ id: m.id, lg: m.lg, p: m.p, hp: m.hp, tr: m.tr, L: m.L, used: m.used, log: m.log.slice(-40), ver: m.ver, over: m.over, win: m.win, why: m.why || '', me, left: Math.max(0, Math.round((TURN_MS - (Date.now() - m.ts)) / 1000)), nlog: m.log.length });

async function getM(id) { const [s] = await pipe([['GET', 'opal:wd:m:' + id]]); return pj(s); }
const putM = (m) => pipe([['SET', 'opal:wd:m:' + m.id, JSON.stringify(m), 'EX', 3600]]);

module.exports = async function handler(req, res) {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) { res.status(503).json({ error: 'storage-belum-diatur' }); return; }
  try {
    const b = req.method === 'POST' ? (typeof req.body === 'string' ? pj(req.body) : req.body) || {} : req.query || {};
    const aksi = String(b.aksi || '');
    const n = clean(b.n, 60), k = nkey(n);
    if (!k) { res.status(400).json({ error: 'nama' }); return; }
    const now = Date.now();

    // kehadiran + daftar pemain online + undangan masuk + status undangan keluar + pertandingan berjalan
    if (aksi === 'hi') {
      const d = clean(b.d, 40) || n;
      const [, h, inv, out, mid] = await pipe([
        ['HSET', ON, k, JSON.stringify({ n, d, ts: now })],
        ['HGETALL', ON], ['GET', 'opal:wd:inv:' + k], ['GET', 'opal:wd:out:' + k], ['GET', 'opal:wd:u:' + k]
      ]);
      const on = []; const dead = [];
      for (let i = 0; i < (h || []).length; i += 2) {
        const o = pj(h[i + 1]); if (!o) continue;
        if (now - o.ts > ONLINE_MS) { if (now - o.ts > 600000) dead.push(h[i]); continue; }
        if (h[i] !== k) on.push({ n: o.n, d: o.d });
      }
      if (dead.length) pipe([['HDEL', ON, ...dead]]).catch(() => {});
      let mm = null;
      if (mid) { const m = await getM(mid); if (m && !m.over) mm = m.id; }
      res.status(200).json({ on, inv: pj(inv), out: pj(out), m: mm });
      return;
    }
    if (aksi === 'ch') {
      const to = nkey(b.to);
      if (!to || to === k) { res.status(400).json({ error: 'tujuan' }); return; }
      const [oh, tu, mu] = await pipe([['HGET', ON, to], ['GET', 'opal:wd:u:' + to], ['GET', 'opal:wd:u:' + k]]);
      const o = pj(oh);
      if (!o || now - o.ts > ONLINE_MS) { res.status(200).json({ ok: false, why: 'offline' }); return; }
      for (const mid of [tu, mu]) if (mid) { const m = await getM(mid); if (m && !m.over) { res.status(200).json({ ok: false, why: mid === tu ? 'sibuk' : 'kamu' }); return; } }
      const id = Math.random().toString(36).slice(2, 10);
      const lg = b.lg === 'en' ? 'en' : 'id';
      await pipe([['SET', 'opal:wd:inv:' + to, JSON.stringify({ id, from: n, fd: clean(b.d, 40) || n, lg, ts: now }), 'EX', 45],
        ['SET', 'opal:wd:out:' + k, JSON.stringify({ id, to: o.n, td: o.d, st: 'wait', ts: now }), 'EX', 60]]);
      res.status(200).json({ ok: true, id });
      return;
    }
    if (aksi === 'no' || aksi === 'ac') {
      const [is] = await pipe([['GET', 'opal:wd:inv:' + k]]);
      const inv = pj(is);
      if (!inv || inv.id !== b.id) { res.status(200).json({ ok: false, why: 'kedaluwarsa' }); return; }
      const fk = nkey(inv.from);
      if (aksi === 'no') {
        await pipe([['DEL', 'opal:wd:inv:' + k], ['SET', 'opal:wd:out:' + fk, JSON.stringify({ id: inv.id, to: n, st: 'no', ts: now }), 'EX', 30]]);
        res.status(200).json({ ok: true }); return;
      }
      const m = { id: inv.id, lg: inv.lg, p: [{ n: inv.from, d: inv.fd }, { n, d: clean(b.d, 40) || n }], hp: [MAXHP, MAXHP], tr: Math.random() < .5 ? 0 : 1, ts: now, L: makeBoard(inv.lg), used: [], log: [], ver: 1, over: false, win: -1, seen: [now, now], to: [0, 0] };
      await pipe([['SET', 'opal:wd:m:' + m.id, JSON.stringify(m), 'EX', 3600], ['SET', 'opal:wd:u:' + fk, m.id, 'EX', 3600], ['SET', 'opal:wd:u:' + k, m.id, 'EX', 3600],
        ['DEL', 'opal:wd:inv:' + k], ['SET', 'opal:wd:out:' + fk, JSON.stringify({ id: m.id, st: 'ac', ts: now }), 'EX', 30]]);
      res.status(200).json({ ok: true, m: pub(m, 1) });
      return;
    }
    if (aksi === 'cancel') { await pipe([['DEL', 'opal:wd:out:' + k]]); res.status(200).json({ ok: true }); return; }

    // pertandingan
    const m = await getM(String(b.id || '').replace(/[^a-z0-9]/g, ''));
    if (!m) { res.status(200).json({ error: 'tidak-ada' }); return; }
    const me = m.p.findIndex(p => nkey(p.n) === k);
    if (me < 0) { res.status(403).json({ error: 'bukan-pemain' }); return; }
    // "terakhir terlihat" disimpan di kunci terpisah supaya membaca pertandingan tidak menimpa langkah pemain lain
    const [, so] = await pipe([['SET', 'opal:wd:s:' + m.id + ':' + me, String(now), 'EX', 3600], ['GET', 'opal:wd:s:' + m.id + ':' + (1 - me)]]);
    m.seen = [0, 0]; m.seen[me] = now; m.seen[1 - me] = +so || m.ts;
    let dirty = true;
    if (aksi === 'm') { dirty = tick(m, now); }
    else if (aksi === 'lv') { if (!m.over) { m.over = true; m.win = 1 - me; m.why = 'lv'; m.ver++; } }
    else if (aksi === 'mv' || aksi === 'sh') {
      tick(m, now);
      if (m.over || m.tr !== me) { res.status(200).json({ ok: false, why: m.over ? 'selesai' : 'bukan-giliran', m: pub(m, me) }); await putM(m); return; }
      if (aksi === 'sh') {
        m.L = m.L.slice(4) + m.L.slice(0, 4); m.log.push({ i: me, k: 's' });
      } else {
        const w = String(b.w || '').toUpperCase().replace(/[^A-Z]/g, '');
        if (w.length < 3 || w.length > 14 || !canMake(w, m.L) || m.used.includes(w) || DENY.test(w) || !/[AIUEO]/.test(w)) {
          res.status(200).json({ ok: false, why: 'kata', m: pub(m, me) }); await putM(m); return;
        }
        const dm = dmgOf(w);
        m.used.push(w); m.hp[1 - me] = Math.max(0, m.hp[1 - me] - dm); m.log.push({ i: me, k: 'w', w, d: dm });
        if (m.hp[1 - me] <= 0) { m.over = true; m.win = me; m.why = 'hp'; }
      }
      m.to[me] = 0; if (!m.over) { m.tr = 1 - me; m.ts = now; } m.ver++;
    } else dirty = false;
    if (dirty) await putM(m);
    res.status(200).json({ ok: true, m: pub(m, me) });
  } catch (e) {
    res.status(500).json({ error: 'server' });
  }
};
