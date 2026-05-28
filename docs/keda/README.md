# Autoscaling Bussig consumers with KEDA

Bussig stores all queue state in PostgreSQL, so the simplest way to scale consumer pods on queue
depth is [KEDA](https://keda.sh)'s built-in [`postgresql` scaler](https://keda.sh/docs/scalers/postgresql/),
which runs a SQL query directly against the database and scales on the returned number.

Bussig exposes a `queue_depth` PL/pgSQL function for exactly this purpose. It is created
automatically by the migrator when the app starts (no extra migration step).

## What `queue_depth` counts

```sql
SELECT bussig.queue_depth('urn:message:Playground:TestMessage');         -- exact count
SELECT bussig.queue_depth('urn:message:Playground:TestMessage', 10000);  -- count, capped at 10000
```

It returns the number of messages **available for processing**, matching what a consumer's
`get_messages` call would pick up:

- `visible_at <= NOW()` — excludes delayed / scheduled messages that aren't due yet,
- `lock_id IS NULL` — excludes in-flight messages currently being processed (this avoids
  scale-down jitter — a pod draining locked messages won't keep replicas alive),
- `delivery_count < max_delivery_count` — excludes retry-exhausted messages,
- main queue only (`type = 1`) — the dead-letter queue is not counted, since its messages are not
  auto-consumed.

So `queue_depth > 0` reliably means "a consumer would receive a message right now."

The optional second argument caps the scan: once that many available messages are counted, scanning
stops and the cap is returned. KEDA only needs depth relative to the target, so capping bounds the
cost of `COUNT` on very large backlogs. Pass nothing (or `NULL`) for an exact count.

> The queue name is the message URN (the value in the `bussig.queues.name` column), e.g.
> `urn:message:Playground:TestMessage`. Use the same string in the manifest.

## Database role for KEDA

Give KEDA a dedicated read-only role scoped to just this function:

```sql
CREATE ROLE keda_scaler LOGIN PASSWORD '<password>';
GRANT USAGE ON SCHEMA bussig TO keda_scaler;
GRANT EXECUTE ON FUNCTION bussig.queue_depth(TEXT, BIGINT) TO keda_scaler;
```

Store its connection string in a Kubernetes Secret referenced by the `TriggerAuthentication`.
The KEDA `postgresql` scaler is written in Go and parses the `connection` value with a libpq-based
driver, so use the **libpq DSN** format (space-separated `key=value`), *not* the .NET/Npgsql
semicolon format that the consumer app uses:

```bash
kubectl create secret generic bussig-keda-db \
  --from-literal=connectionString='host=postgres.mynamespace.svc.cluster.local port=5432 dbname=mydb user=keda_scaler password=<password> sslmode=require'
```

A `postgresql://keda_scaler:<password>@host:5432/mydb?sslmode=require` URI works too. Note libpq keys
differ from Npgsql: `dbname`/`user`/`sslmode`, not `Database`/`Username`.

Alternatively, skip the connection string entirely and let the scaler assemble it from discrete
`metadata` fields (`host`, `port`, `userName`, `dbName`, `sslmode`) plus a `password` parameter on
the `TriggerAuthentication` — see the KEDA scaler docs.

## Apply the ScaledObject

See [`scaledobject-postgresql.yaml`](./scaledobject-postgresql.yaml). One `ScaledObject` per
consumer Deployment / queue. `targetQueryValue` is roughly the number of pending messages each
replica should handle; tune it together with `maxReplicaCount`.

```bash
kubectl apply -f scaledobject-postgresql.yaml
kubectl get scaledobject
kubectl get hpa            # KEDA manages an HPA under the hood
```
