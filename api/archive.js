// 기록을 별도의 '기록 보관소' 사이트로 대신 보내는 서버 함수.
// Vercel 환경 변수: ARCHIVE_URL (보관소 주소), ARCHIVE_TOKEN (보관소와 같은 비밀 값). 둘 다 없으면 꺼져 있어요.
// 브라우저가 아니라 이 서버가 보내므로, 보관소에는 게임 주소가 전달되지 않아요.
module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const U = (process.env.ARCHIVE_URL || '').replace(/\/+$/, ''), T = process.env.ARCHIVE_TOKEN || '';
  if (req.method === 'GET') return res.status(200).json({ on: !!(U && T) });
  if (req.method !== 'POST') return res.status(405).json({ error: 'method' });
  const origin = req.headers.origin;
  if (origin) { try { if (new URL(origin).host !== req.headers.host) return res.status(403).json({ error: 'forbidden' }); } catch (e) { return res.status(403).json({ error: 'forbidden' }); } }
  if (!U || !T) return res.status(200).json({ ok: false, off: true });
  let b = req.body; if (typeof b === 'string') { try { b = JSON.parse(b); } catch (e) { b = null; } }
  if (!b || typeof b !== 'object') return res.status(400).json({ error: 'bad' });
  const payload = JSON.stringify({ recs: b.recs, chat: b.chat, graph: b.graph });
  if (payload.length > 900000) return res.status(413).json({ error: 'too large' });
  try {
    const r = await fetch(U + '/api/archive', { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + T }, body: payload });
    const j = await r.json().catch(() => ({}));
    return res.status(200).json({ ok: !!j.ok });
  } catch (e) { return res.status(200).json({ ok: false }); }
};
