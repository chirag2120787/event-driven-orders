# Load test

[`create-orders.js`](create-orders.js) is a [k6](https://k6.io) script that places orders at a
fixed arrival rate and then polls each order until the payment saga has settled it. Besides the
usual HTTP metrics it reports:

| Metric                  | Meaning                                                                 |
|-------------------------|-------------------------------------------------------------------------|
| `order_settle_time`     | POST to PAID/CANCELLED as a client sees it: outbox poll + Kafka + both consumers |
| `order_settled_in_time` | Share of orders settled within 10 s                                     |

An arrival-rate executor is used on purpose: it keeps sending at the target rate even when the
system slows down, so latency shows up as latency instead of being hidden by fewer requests
(coordinated omission).

## Run

```bash
docker compose up -d --build          # from the repository root
k6 run load/create-orders.js          # 50 orders/s for 2 minutes

# Tune it
k6 run -e RATE=200 -e DURATION=5m -e DECLINE_SHARE=0.2 load/create-orders.js
k6 run -e BASE_URL=http://orders.staging.internal load/create-orders.js
```

Without a local k6 installation:

```bash
docker run --rm -i --network host grafana/k6 run - < load/create-orders.js
```

## What to watch while it runs

Open Grafana at <http://localhost:3000> (Explore → Prometheus/Mimir) and look at:

- `outbox_messages_pending` — should stay near zero; a growing backlog means the relay cannot keep up
  (raise `OUTBOX_BATCH_SIZE`, lower `OUTBOX_POLL_INTERVAL`, or move to CDC — see ADR 0001).
- `spring_kafka_listener_seconds` — consumer processing time per record.
- `messaging_messages_dead_lettered_total` — must stay at zero for well-formed traffic.
- `orders_transitions_total` — PAID + CANCELLED should track PENDING.

Thresholds in the script fail the run (non-zero exit code) when the API or the saga gets too slow,
so it can be used as a gate in a performance pipeline.
