import test from 'node:test'; import assert from 'node:assert/strict'; import http from 'node:http';
import { OrderSystem, ConcurrencyError } from '../docs/engine.js'; import { handler } from '../server.js';
const mk = () => { const s = new OrderSystem(() => 1000); s.handle({ type: 'CreateOrder', orderId: 'o1', customer: 'Asha' }); return s; };
test('happy path builds state and read model', () => {
  const s = mk(); s.handle({ type: 'AddItem', orderId: 'o1', sku: 'pen', qty: 2, price: 5 }); s.handle({ type: 'AddItem', orderId: 'o1', sku: 'ink', qty: 1, price: 20 });
  s.handle({ type: 'Pay', orderId: 'o1' }); s.handle({ type: 'Ship', orderId: 'o1' });
  assert.equal(s.stateAt('o1').status, 'shipped'); assert.equal(s.proj.orders.o1.total, 30); assert.equal(s.proj.revenue, 30); assert.deepEqual(s.proj.byStatus, { open: 0, shipped: 1, paid: 0 });
});
test('business rules reject bad commands and write no events', () => {
  const s = mk(); const n = s.store.events.length;
  assert.throws(() => s.handle({ type: 'Ship', orderId: 'o1' }), /paid before/); assert.throws(() => s.handle({ type: 'Pay', orderId: 'o1' }), /empty/); assert.throws(() => s.handle({ type: 'CreateOrder', orderId: 'o1', customer: 'x' }), /exists/);
  assert.equal(s.store.events.length, n);
});
test('optimistic concurrency', () => { const s = mk(); s.handle({ type: 'AddItem', orderId: 'o1', sku: 'a', qty: 1, price: 1, expectedVersion: 1 }); assert.throws(() => s.handle({ type: 'AddItem', orderId: 'o1', sku: 'b', qty: 1, price: 1, expectedVersion: 1 }), ConcurrencyError); });
test('commandId makes retries idempotent', () => { const s = mk(); const c = { type: 'AddItem', orderId: 'o1', sku: 'a', qty: 1, price: 3, commandId: 'k1' }; s.handle(c); const r = s.handle(c); assert.equal(r.duplicate, true); assert.equal(s.proj.orders.o1.total, 3); });
test('time travel: state and read model at an earlier sequence', () => {
  const s = mk(); s.handle({ type: 'AddItem', orderId: 'o1', sku: 'a', qty: 1, price: 10 }); s.handle({ type: 'Pay', orderId: 'o1' }); s.handle({ type: 'Cancel', orderId: 'o1' });
  assert.equal(s.stateAt('o1', 3).status, 'paid'); assert.equal(s.replayAll(3).revenue, 10); assert.equal(s.proj.revenue, 0); assert.equal(s.stateAt('o1').refund, 10);
});
test('replaying the whole log reproduces live projections', () => {
  const s = mk(); s.handle({ type: 'CreateOrder', orderId: 'o2', customer: 'B' }); s.handle({ type: 'AddItem', orderId: 'o2', sku: 'x', qty: 3, price: 4 }); s.handle({ type: 'RemoveItem', orderId: 'o2', sku: 'x', qty: 1 }); s.handle({ type: 'Pay', orderId: 'o2' });
  assert.equal(s.proj.orders.o2.total, 8); assert.ok(s.verify());
});
test('projection is idempotent on re-delivered events', () => { const s = mk(); const before = JSON.stringify(s.proj.snapshot()); for (const e of s.store.events) s.proj.apply(e); assert.equal(JSON.stringify(s.proj.snapshot()), before); });
test('HTTP: command, read model, replay', async () => {
  const srv = http.createServer(handler).listen(0); const port = srv.address().port;
  const call = (m, p, b) => new Promise(r => { const q = http.request({ port, method: m, path: p, headers: { 'content-type': 'application/json' } }, res => { let d = ''; res.on('data', c => d += c); res.on('end', () => r({ code: res.statusCode, json: JSON.parse(d) })); }); q.end(b && JSON.stringify(b)); });
  assert.equal((await call('POST', '/commands', { type: 'CreateOrder', orderId: 'h1', customer: 'Z' })).code, 200);
  assert.equal((await call('POST', '/commands', { type: 'Ship', orderId: 'h1' })).code, 400);
  assert.equal((await call('GET', '/orders')).json.orders.length, 1);
  assert.equal((await call('POST', '/rebuild')).json.matchedBeforeRebuild, true); srv.close();
});
