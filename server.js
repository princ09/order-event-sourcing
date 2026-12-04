import http from 'node:http';
import { OrderSystem, ConcurrencyError } from './docs/engine.js';
const sys = new OrderSystem();
const CORS = { 'access-control-allow-origin': '*', 'access-control-allow-methods': 'GET,POST,OPTIONS', 'access-control-allow-headers': 'content-type' };
const send = (res, c, o) => { res.writeHead(c, { 'content-type': 'application/json', ...CORS }); res.end(JSON.stringify(o)); };
export const handler = (req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  if (u.pathname === '/health') return send(res, 200, { ok: true, events: sys.store.events.length });
  if (u.pathname === '/events') return send(res, 200, { events: sys.store.all(+u.searchParams.get('from') || 0).slice(-500) });
  if (u.pathname === '/orders') { const at = u.searchParams.get('at'); const p = at ? sys.replayAll(+at) : sys.proj; return send(res, 200, { orders: Object.values(p.orders), revenue: p.revenue, byStatus: p.byStatus, skuUnits: p.skuUnits, checkpoint: p.checkpoint }); }
  if (u.pathname.startsWith('/orders/')) { const id = decodeURIComponent(u.pathname.slice(8)); return send(res, 200, { id, state: sys.stateAt(id, +u.searchParams.get('at') || Infinity), version: sys.store.versions.get(id) || 0 }); }
  if (u.pathname === '/rebuild' && req.method === 'POST') { const same = sys.verify(); sys.rebuildProjections(); return send(res, 200, { matchedBeforeRebuild: same, checkpoint: sys.proj.checkpoint }); }
  if (u.pathname === '/commands' && req.method === 'POST') {
    let d = '', n = 0; req.on('data', c => { n += c.length; if (n > 10000) req.destroy(); else d += c; });
    return req.on('end', () => {
      try {
        if (sys.store.events.length > 5000) return send(res, 507, { error: 'demo store full, restart to reset' });
        send(res, 200, sys.handle(JSON.parse(d || '{}')));
      } catch (e) { send(res, e instanceof ConcurrencyError ? 409 : 400, { error: e.message }); }
    });
  }
  send(res, 404, { error: 'not found' });
};
if (process.argv[1] === new URL(import.meta.url).pathname) http.createServer(handler).listen(process.env.PORT || 3000, () => console.log('listening'));
