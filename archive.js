// 기록 보관소 API. 저장소: Vercel > Storage > Upstash for Redis 를 이 프로젝트에 연결하세요.
// 환경 변수 ARCHIVE_TOKEN: 기록을 보낼 때 필요한 비밀 값 (게임 쪽에도 같은 값을 넣어요).
// 읽기(GET)는 누구나, 쓰기(POST)는 토큰이 맞을 때만 돼요.
const R_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const R_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TOKEN = process.env.ARCHIVE_TOKEN || '';
const KINDS = ['story', 'event', 'gate', 'battle', 'duel', 'episode'];
const MAX_PER_KIND = 1500, MAX_CHAT = 6000;

async function redis(cmds) {
  if (!R_URL || !R_TOKEN) throw new Error('redis-env-missing');
  const r = await fetch(R_URL + '/pipeline', { method: 'POST', headers: { Authorization: `Bearer ${R_TOKEN}`, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  const j = await r.json().catch(() => null);
  if (!Array.isArray(j)) throw new Error('redis: ' + String((j && (j.error || j.message)) || r.status).slice(0, 140));
  return j.map(x => x.result);
}
const s = (v, n) => String(v == null ? '' : v).slice(0, n);
function cleanLines(a) {
  return (Array.isArray(a) ? a : []).slice(0, 600).map(x => ({ t: ['say', 'narr', 'act', 'sys'].includes(x && x.t) ? x.t : 'sys', sp: s(x && x.sp, 24), x: s(x && x.x, 20000) }));
}
const HEX = /^#[0-9a-fA-F]{3,8}$/;
function cleanCols(o) { const out = {}; if (o && typeof o === 'object') Object.keys(o).slice(0, 12).forEach(k => { if (HEX.test(String(o[k]))) out[s(k, 24)] = String(o[k]); }); return out; }
function cleanRec(r) {
  if (!r || !KINDS.includes(r.kind)) return null;
  const t = Number(r.t); if (!t) return null;
  return { id: s(r.id, 40), t, kind: r.kind, icon: s(r.icon, 8), title: s(r.title, 400), sub: s(r.sub, 600), ok: r.ok === true ? true : r.ok === false ? false : null,
    names: (Array.isArray(r.names) ? r.names : []).slice(0, 8).map(x => s(x, 24)), how: (Array.isArray(r.how) ? r.how : []).slice(0, 60).map(x => s(x, 3000)), epi: s(r.epi, 4000), full: cleanLines(r.full), cols: cleanCols(r.cols) };
}
function cleanGraph(g) {
  if (!g || typeof g !== 'object') return null;
  const T = (v, n) => s(v, n), A = (v, n, m) => (Array.isArray(v) ? v : []).slice(0, n).map(x => T(x, m));
  const prof = p => { p = p && typeof p === 'object' ? p : {}; return { w: T(p.w, 600), i: T(p.i, 3000), one: T(p.one, 1000), look: T(p.look, 3000), per: T(p.per, 3000), sp: T(p.sp, 3000), val: T(p.val, 2000), goal: T(p.goal, 2000), fear: T(p.fear, 2000), ab: T(p.ab, 3000), q: T(p.q, 2000), lines: A(p.lines, 10, 1000), lv: Math.max(0, Math.min(99, Math.round(Number(p.lv) || 0))), at: (Array.isArray(p.at) ? p.at : []).slice(0, 6).map(x => Math.max(0, Math.min(40, Math.round(Number(x) || 0)))), sk: (Array.isArray(p.sk) ? p.sk : []).slice(0, 30).map(x => [T(x && x[0], 60), T(x && x[1], 6), Math.max(0, Math.min(9, Math.round(Number(x && x[2]) || 0)))]), it: (Array.isArray(p.it) ? p.it : []).slice(0, 60).map(x => [T(x && x[0], 80), T(x && x[1], 1500), T(x && x[2], 60), T(x && x[3], 120), Math.max(1, Math.min(9, Math.round(Number(x && x[4]) || 1)))]), xp: Math.max(0, Math.min(99999, Math.round(Number(p.xp) || 0))), xn: Math.max(0, Math.min(99999, Math.round(Number(p.xn) || 0))), ua: (Array.isArray(p.ua) ? p.ua : []).slice(0, 20).map(x => [T(x && x[0], 80), T(x && x[1], 20), T(x && x[2], 1500)]), img: typeof p.img === 'string' && /^data:image\/png;base64,[A-Za-z0-9+\/=]{1,6000}$/.test(p.img) ? p.img : '' }; };
  const chars = (Array.isArray(g.chars) ? g.chars : []).map(c => ({ n: s(c && c.n, 24), c: HEX.test(String(c && c.c)) ? String(c.c) : '', p: prof(c && c.p) })).filter(c => c.n);
  const names = new Set(chars.map(c => c.n));
  const bonds = (Array.isArray(g.bonds) ? g.bonds : []).map(b => [s(b && b[0], 24), s(b && b[1], 24), Math.max(-100, Math.min(100, Math.round(Number(b && b[2]) || 0)))]).filter(b => names.has(b[0]) && names.has(b[1]));
  const pairs = (Array.isArray(g.pairs) ? g.pairs : []).map(p => [s(p && p[0], 24), s(p && p[1], 24)]).filter(p => names.has(p[0]) && names.has(p[1]));
  return { chars, bonds, pairs, e: Math.max(0, Math.min(12, Math.round(Number(g.e) || 0))), ep: Math.max(0, Math.min(100, Math.round(Number(g.ep) || 0))) };
}
function metaOf(g) {
  const str = JSON.stringify(g.chars || []); let h = 5381;
  for (let i = 0; i < str.length; i++) h = ((h << 5) + h + str.charCodeAt(i)) | 0;
  return { e: g.e || 0, ep: g.ep || 0, h: String(h) + ':' + str.length };
}
module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!R_URL || !R_TOKEN) return res.status(503).json({ error: 'storage' });
  try {
    if (req.method === 'GET') {
      const q = req.query || {};
      if (q.stats) {
        const days = Math.max(7, Math.min(120, Number(q.days) || 84)), tz = Math.max(-840, Math.min(840, Number(q.tz) || 0)) * 60000, D = 86400000;
        const today = Math.floor((Date.now() - tz) / D) * D + tz;
        const groups = [['chat', ['chat']], ['story', ['recs:story']], ['event', ['recs:event', 'recs:gate', 'recs:battle', 'recs:duel', 'recs:episode']]];
        const cmds = [], idx = [];
        for (let i = days - 1; i >= 0; i--) { const a = today - i * D, b = a + D - 1; groups.forEach(([g, keys]) => keys.forEach(k => { cmds.push(['ZCOUNT', k, String(a), String(b)]); idx.push([days - 1 - i, g]); })); }
        const rs = await redis(cmds);
        const out = Array.from({ length: days }, (_, i) => ({ t: today - (days - 1 - i) * D, chat: 0, story: 0, event: 0 }));
        rs.forEach((v, i) => { out[idx[i][0]][idx[i][1]] += Number(v) || 0; });
        return res.status(200).json({ days: out });
      }
      if (q.wstate) {
        // 가벼운 상태 확인: 세계 상태 막대와 캐릭터 정보가 바뀌었는지만 알려 줘요 (대역폭 절약)
        let [m] = await redis([['GET', 'gmeta']]);
        let meta = null; try { meta = m ? JSON.parse(m) : null; } catch (e) {}
        if (!meta) {
          const [g] = await redis([['GET', 'graph']]);
          let gr = null; try { gr = g ? JSON.parse(g) : null; } catch (e) {}
          if (gr) { meta = metaOf(gr); await redis([['SET', 'gmeta', JSON.stringify(meta)]]); }
        }
        return res.status(200).json(meta || {});
      }
      if (q.graph) {
        const [g, sn] = await redis([['GET', 'graph'], ['ZRANGE', 'bsnap', '-150', '-1']]);
        let graph = null; try { graph = g ? JSON.parse(g) : null; } catch (e) {}
        return res.status(200).json({ graph, snaps: (sn || []).map(x => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean) });
      }
      if (!q.kind) {
        const cnt = await redis([...KINDS.map(k => ['ZCARD', 'recs:' + k]), ['ZCARD', 'chat']]);
        const o = {}; KINDS.forEach((k, i) => o[k] = cnt[i] || 0); o.chat = cnt[KINDS.length] || 0;
        return res.status(200).json({ counts: o });
      }
      const n = Math.max(1, Math.min(40, Number(q.n) || 20));
      const max = q.before ? '(' + Number(q.before) : '+inf';
      if (q.kind === 'chat' && q.since) {
        const [m] = await redis([['ZRANGEBYSCORE', 'chat', '(' + Number(q.since), '+inf', 'LIMIT', '0', '60']]);
        return res.status(200).json({ items: (m || []).map(x => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean).reverse() });
      }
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
    const dels = (Array.isArray(b.del) ? b.del : []).map(x => String(x || '').slice(0, 64)).filter(x => x).slice(0, 20), delSet = new Set(dels);
    const cleaned = (Array.isArray(b.recs) ? b.recs : []).slice(0, 20).map(raw => cleanRec(raw)).filter(r => r && r.id && !delSet.has(r.id));
    // 보낸 기록에 장면(full)이 없으면 보관소에 이미 있는 장면을 지우지 않고 그대로 유지
    const noFull = cleaned.filter(r => !(Array.isArray(r.full) && r.full.length));
    if (noFull.length) {
      const [ex] = await redis([['HMGET', 'rec', ...noFull.map(r => r.id)]]);
      (ex || []).forEach((v, i) => { try { const o = JSON.parse(v); if (o && Array.isArray(o.full) && o.full.length) noFull[i].full = o.full; } catch (e) {} });
    }
    cleaned.forEach(r => {
      cmds.push(['HSET', 'rec', r.id, JSON.stringify(r)], ['ZADD', 'recs:' + r.kind, String(r.t), r.id]);
    });
    dels.forEach(id => { cmds.push(['HDEL', 'rec', id]); KINDS.forEach(k => cmds.push(['ZREM', 'recs:' + k, id])); });
    (Array.isArray(b.chat) ? b.chat : []).slice(0, 120).forEach(m => {
      const t = Number(m && m.t); if (!t) return;
      cmds.push(['ZREMRANGEBYSCORE', 'chat', String(t), String(t)]);
      cmds.push(['ZADD', 'chat', String(t), JSON.stringify({ t, n: s(m.n, 24), x: s(m.x, 400), s: m.s ? 1 : 0, c: HEX.test(String(m.c || '')) ? String(m.c) : '' })]);
    });
    // 예전 버전 게임이 보낸 캐릭터 정보(v 없음)는 최신 정보를 덮어쓰지 않도록 무시
    const graph = b.graph && Number(b.graph.v) >= 2 ? cleanGraph(b.graph) : null;
    if (graph) {
      const now = Date.now();
      cmds.push(['SET', 'graph', JSON.stringify(graph)], ['SET', 'gmeta', JSON.stringify(metaOf(graph))]);
      const [last] = await redis([['ZREVRANGE', 'bsnap', '0', '0', 'WITHSCORES']]);
      let ok = true;
      if (last && last.length >= 2) {
        let prev = null; try { prev = JSON.parse(last[0]); } catch (e) {}
        const lt = Number(last[1]) || 0;
        const key = x => JSON.stringify(x);
        const names = graph.chars.map(c => c.n);
        const bs = graph.bonds.map(x => [names.indexOf(x[0]), names.indexOf(x[1]), x[2]]);
        const same = prev && key(prev.b) === key(bs) && prev.e === graph.e && key(prev.n) === key(names);
        ok = same ? now - lt > 6 * 3600000 : now - lt > 10 * 60000;
      }
      if (ok) {
        const names = graph.chars.map(c => c.n);
        cmds.push(['ZADD', 'bsnap', String(now), JSON.stringify({ t: now, e: graph.e, n: names, b: graph.bonds.map(x => [names.indexOf(x[0]), names.indexOf(x[1]), x[2]]) })], ['ZREMRANGEBYRANK', 'bsnap', '0', '-401']);
      }
    }
    if (cmds.length) {
      await redis(cmds);
      await redis([...KINDS.map(k => ['ZREMRANGEBYRANK', 'recs:' + k, '0', String(-(MAX_PER_KIND + 1))]), ['ZREMRANGEBYRANK', 'chat', '0', String(-(MAX_CHAT + 1))]]);
    }
    return res.status(200).json({ ok: true, saved: cmds.length });
  } catch (e) { return res.status(500).json({ error: 'server', why: String(e && e.message || e).slice(0, 160) }); }
};
