# Event-sourced order system (CQRS)

An order service where the source of truth is an append-only event log, not a table of current rows. Node backend plus a static page with a replay UI.

- **Live demo:** https://princ09.github.io/order-event-sourcing/ (pick "Live API" to use the Render backend)
- **API:** https://order-event-sourcing.onrender.com/health

## What it does
- **Commands to events:** `CreateOrder`, `AddItem`, `RemoveItem`, `Pay`, `Ship`, `Cancel`. Each is checked against the current state (for example, you cannot ship an unpaid order) and produces events or an error, never a partial write.
- **Optimistic concurrency:** a command may carry `expectedVersion`; a stale version gets HTTP 409. `commandId` makes retries idempotent.
- **CQRS read models:** orders table, revenue, status counts and units per SKU are projections fed by the log, with a checkpoint so re-delivery does nothing.
- **Replay:** rebuild any order's state or the whole read model at any past event number (the slider), and verify that a full rebuild matches the live projection.

## API
`POST /commands`, `GET /orders[?at=seq]`, `GET /orders/:id[?at=seq]`, `GET /events?from=seq`, `POST /rebuild`.

## Run
    npm test
    npm start

## Honest limits
- The log lives in memory on one process. There is no durable storage, no snapshots of aggregates, no multi-node projection workers or message broker; this shows the pattern, not a production store.
- Money is a plain number with no currency or rounding rules. Stock levels are not checked.
- Server state is shared by all visitors and resets on restart. Render free sleeps when idle (about 50 s to wake). The demo store stops accepting commands after 5000 events. No auth.
