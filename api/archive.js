// 기록 보관소 API. 저장소: Vercel > Storage > Upstash for Redis 를 이 프로젝트에 연결하세요.
// 환경 변수 ARCHIVE_TOKEN: 기록을 보낼 때 필요한 비밀 값 (게임 쪽에도 같은 값을 넣어요).
// 읽기(GET)는 누구나, 쓰기(POST)는 토큰이 맞을 때만 돼요.
const R_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const R_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TOKEN = process.env.ARCHIVE_TOKEN || '';
const KINDS = ['story', 'event', 'gate', 'battle', 'duel', 'episode'];
const MAX_PER_KIND = 1500, MAX_CHAT = 6000;

async function redis(cmds) {
  const r = await fetch(R_URL + '/pipeline', { method: 'POST', headers: { Authorization: `Bearer ${R_TOKEN}`, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  const j = await r.json();
  if (!Array.isArray(j)) throw new Error('redis');
  return j.map(x => x.result);
}
const s = (v, n) => String(v == null ? '' : v).slice(0, n);
function cleanLines(a) {
  return (Array.isArray(a) ? a : []).slice(0, 220).map(x => ({ t: ['say', 'narr', 'act', 'sys'].includes(x && x.t) ? x.t : 'sys', sp: s(x && x.sp, 24), x: s(x && x.x, 600) }));
}
const HEX = /^#[0-9a-fA-F]{3,8}$/;
function cleanCols(o) { const out = {}; if (o && typeof o === 'object') Object.keys(o).slice(0, 12).forEach(k => { if (HEX.test(String(o[k]))) out[s(k, 24)] = String(o[k]); }); return out; }
function cleanRec(r) {
  if (!r || !KINDS.includes(r.kind)) return null;
  const t = Number(r.t); if (!t) return null;
  return { id: s(r.id, 40), t, kind: r.kind, icon: s(r.icon, 8), title: s(r.title, 140), sub: s(r.sub, 200), ok: r.ok === true ? true : r.ok === false ? false : null,
    names: (Array.isArray(r.names) ? r.names : []).slice(0, 8).map(x => s(x, 24)), how: (Array.isArray(r.how) ? r.how : []).slice(0, 10).map(x => s(x, 200)), epi: s(r.epi, 1500), full: cleanLines(r.full), cols: cleanCols(r.cols) };
}
module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!R_URL || !R_TOKEN) return res.status(503).json({ error: 'storage' });
  try {
    if (req.method === 'GET') {
      const q = req.query || {};
      if (!q.kind) {
        const cnt = await redis([...KINDS.map(k => ['ZCARD', 'recs:' + k]), ['ZCARD', 'chat']]);
        const o = {}; KINDS.forEach((k, i) => o[k] = cnt[i] || 0); o.chat = cnt[KINDS.length] || 0;
        return res.status(200).json({ counts: o });
      }
      const n = Math.max(1, Math.min(40, Number(q.n) || 20));
      const max = q.before ? '(' + Number(q.before) : '+inf';
      if (q.kind === 'chat') {
        const [m] = await redis([['ZREVRANGEBYSCORE', 'chat', max, '-inf', 'LIMIT', '0', String(Math.min(200, n * 5))]]);
        return res.status(200).json({ items: (m || []).map(x => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean) });
      }
      const kinds = String(q.kind).split(',').filter(k => KINDS.includes(k));
      if (!kinds.length) return res.status(400).json({ error: 'kind' });
      const lists = await redis(kinds.map(k => ['ZREVRANGEBYSCORE', 'recs:' + k, max, '-inf', 'WITHSCORES', 'LIMIT', '0', String(n)]));
      let ids = [];
      lists.forEach(l => { for (let i = 0; i < (l || []).length; i += 2) ids.push({ id: l[i], t: Number(l[i + 1]) }); });
      ids.sort((a, b) => b.t - a.t); ids = ids.slice(0, n);
      if (!ids.length) return res.status(200).json({ items: [] });
      const [rows] = await redis([['HMGET', 'rec', ...ids.map(x => x.id)]]);
      return res.status(200).json({ items: (rows || []).map(x => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean) });
    }
    if (req.method !== 'POST') return res.status(405).json({ error: 'method' });
    const auth = String(req.headers.authorization || '');
    if (!TOKEN || auth !== 'Bearer ' + TOKEN) return res.status(401).json({ error: 'auth' });
    let b = req.body; if (typeof b === 'string') { try { b = JSON.parse(b); } catch (e) { b = null; } }
    if (!b) return res.status(400).json({ error: 'bad' });
    const cmds = [];
    (Array.isArray(b.recs) ? b.recs : []).slice(0, 20).forEach(raw => {
      const r = cleanRec(raw); if (!r || !r.id) return;
      cmds.push(['HSET', 'rec', r.id, JSON.stringify(r)], ['ZADD', 'recs:' + r.kind, String(r.t), r.id]);
    });
    (Array.isArray(b.chat) ? b.chat : []).slice(0, 120).forEach(m => {
      const t = Number(m && m.t); if (!t) return;
      cmds.push(['ZADD', 'chat', String(t), JSON.stringify({ t, n: s(m.n, 24), x: s(m.x, 400), s: m.s ? 1 : 0, c: HEX.test(String(m.c || '')) ? String(m.c) : '' })]);
    });
    if (cmds.length) {
      await redis(cmds);
      await redis([...KINDS.map(k => ['ZREMRANGEBYRANK', 'recs:' + k, '0', String(-(MAX_PER_KIND + 1))]), ['ZREMRANGEBYRANK', 'chat', '0', String(-(MAX_CHAT + 1))]]);
    }
    return res.status(200).json({ ok: true, saved: cmds.length });
  } catch (e) { return res.status(500).json({ error: 'server' }); }
};
