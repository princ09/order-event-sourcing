// Event-sourced order system: append-only store, aggregate, projections, replay.
export class ConcurrencyError extends Error {}
export class EventStore {
  constructor() { this.events = []; this.versions = new Map(); this.subs = []; }
  append(streamId, expectedVersion, newEvents, now = Date.now()) {
    const cur = this.versions.get(streamId) || 0;
    if (expectedVersion != null && expectedVersion !== cur) throw new ConcurrencyError(`expected v${expectedVersion}, stream is at v${cur}`);
    const out = newEvents.map((e, i) => ({ seq: this.events.length + i + 1, streamId, version: cur + i + 1, type: e.type, data: e.data, at: now }));
    this.events.push(...out); this.versions.set(streamId, cur + out.length);
    for (const s of this.subs) for (const e of out) s(e);
    return out;
  }
  stream(id, upToSeq = Infinity) { return this.events.filter(e => e.streamId === id && e.seq <= upToSeq); }
  all(from = 0, upToSeq = Infinity) { return this.events.filter(e => e.seq > from && e.seq <= upToSeq); }
}
// ---- aggregate: decide(state, command) -> events ; evolve(state, event) -> state
export const initial = () => ({ exists: false, status: 'none', items: {}, total: 0, paid: 0 });
export function evolve(s, e) {
  const d = e.data;
  switch (e.type) {
    case 'OrderCreated': return { ...s, exists: true, status: 'open', customer: d.customer };
    case 'ItemAdded': { const items = { ...s.items }; const it = items[d.sku] || { qty: 0, price: d.price }; items[d.sku] = { qty: it.qty + d.qty, price: d.price }; return { ...s, items, total: s.total + d.qty * d.price }; }
    case 'ItemRemoved': { const items = { ...s.items }; const it = items[d.sku]; const q = Math.min(it.qty, d.qty); items[d.sku] = { ...it, qty: it.qty - q }; if (items[d.sku].qty === 0) delete items[d.sku]; return { ...s, items, total: s.total - q * it.price }; }
    case 'OrderPaid': return { ...s, status: 'paid', paid: d.amount };
    case 'OrderShipped': return { ...s, status: 'shipped' };
    case 'OrderCancelled': return { ...s, status: 'cancelled', refund: s.paid };
    default: return s;
  }
}
export const rebuild = (events) => events.reduce(evolve, initial());
export function decide(s, c) {
  const need = (ok, msg) => { if (!ok) throw new Error(msg); };
  switch (c.type) {
    case 'CreateOrder': need(!s.exists, 'order already exists'); need(c.customer, 'customer required'); return [{ type: 'OrderCreated', data: { customer: String(c.customer).slice(0, 60) } }];
    case 'AddItem': need(s.status === 'open', 'order is not open'); need(c.sku && c.qty > 0 && c.qty <= 100 && c.price >= 0, 'invalid item'); return [{ type: 'ItemAdded', data: { sku: String(c.sku).slice(0, 30), qty: c.qty | 0, price: +c.price } }];
    case 'RemoveItem': need(s.status === 'open', 'order is not open'); need(s.items[c.sku] && c.qty > 0, 'no such item'); return [{ type: 'ItemRemoved', data: { sku: c.sku, qty: c.qty | 0 } }];
    case 'Pay': need(s.status === 'open', 'order is not open'); need(s.total > 0, 'empty order'); return [{ type: 'OrderPaid', data: { amount: s.total } }];
    case 'Ship': need(s.status === 'paid', 'order must be paid before shipping'); return [{ type: 'OrderShipped', data: {} }];
    case 'Cancel': need(['open', 'paid'].includes(s.status), 'cannot cancel a ' + s.status + ' order'); return [{ type: 'OrderCancelled', data: {} }];
    default: throw new Error('unknown command');
  }
}
// ---- projections (read models), updated by subscribing to the store; checkpointed so replay is idempotent
export class Projections {
  constructor() { this.reset(); }
  reset() { this.checkpoint = 0; this.orders = {}; this.revenue = 0; this.byStatus = {}; this.skuUnits = {}; }
  apply(e) {
    if (e.seq <= this.checkpoint) return; // already applied
    const o = this.orders[e.streamId] || (this.orders[e.streamId] = { id: e.streamId, status: 'open', total: 0, items: 0, customer: '' });
    const before = o.status;
    const d = e.data;
    if (e.type === 'OrderCreated') o.customer = d.customer;
    if (e.type === 'ItemAdded') { o.total += d.qty * d.price; o.items += d.qty; this.skuUnits[d.sku] = (this.skuUnits[d.sku] || 0) + d.qty; }
    if (e.type === 'ItemRemoved') { const p = this._price(e.streamId, d.sku); o.total -= d.qty * p; o.items -= d.qty; this.skuUnits[d.sku] -= d.qty; }
    if (e.type === 'OrderPaid') { o.status = 'paid'; this.revenue += d.amount; }
    if (e.type === 'OrderShipped') o.status = 'shipped';
    if (e.type === 'OrderCancelled') { o.status = 'cancelled'; if (before === 'paid') this.revenue -= o.total; }
    if (e.type === 'OrderCreated') this.byStatus.open = (this.byStatus.open || 0) + 1; else if (o.status !== before) { this.byStatus[before]--; this.byStatus[o.status] = (this.byStatus[o.status] || 0) + 1; }
    this.checkpoint = e.seq;
  }
  _price(id, sku) { return this.prices?.[id + '|' + sku] ?? 0; }
  snapshot() { return JSON.parse(JSON.stringify({ orders: this.orders, revenue: this.revenue, byStatus: this.byStatus, skuUnits: this.skuUnits, checkpoint: this.checkpoint })); }
}
// price tracking helper so removals can be priced: projections observe prices from ItemAdded
const origApply = Projections.prototype.apply;
Projections.prototype.apply = function (e) { if (e.type === 'ItemAdded') (this.prices ||= {})[e.streamId + '|' + e.data.sku] = e.data.price; origApply.call(this, e); };

export class OrderSystem {
  constructor(now = () => Date.now()) { this.store = new EventStore(); this.proj = new Projections(); this.now = now; this.store.subs.push(e => this.proj.apply(e)); this.processed = new Map(); }
  // handle a command; idempotent per commandId; optimistic concurrency via expectedVersion
  handle(c) {
    if (c.commandId && this.processed.has(c.commandId)) return { ...this.processed.get(c.commandId), duplicate: true };
    const id = String(c.orderId || '').slice(0, 40); if (!id) throw new Error('orderId required');
    const s = rebuild(this.store.stream(id));
    const events = decide(s, c);
    const out = this.store.append(id, c.expectedVersion ?? null, events, this.now());
    const r = { events: out }; if (c.commandId) this.processed.set(c.commandId, r); return r;
  }
  stateAt(id, upToSeq = Infinity) { return rebuild(this.store.stream(id, upToSeq)); }
  // rebuild all read models from the log; returns whether they match the live ones
  replayAll(upToSeq = Infinity) { const p = new Projections(); for (const e of this.store.all(0, upToSeq)) p.apply(e); return p; }
  verify() { const a = JSON.stringify(this.proj.snapshot()), b = JSON.stringify(this.replayAll().snapshot()); return a === b; }
  rebuildProjections() { this.proj = this.replayAll(); this.store.subs = [e => this.proj.apply(e)]; }
}
