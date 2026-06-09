# Bussig
Postgres Message Bus for .NET

- Queues, dead letter queues
- Manual or automatic queue name/topic creation
- Ability to delay re-processing of message when abandoning. Backoff setting.
- Topics/subscription and DL
- Possibly async fan out (one insert into topic outbox)
- Serialization support (System.Text.Json, Newtonsoft.Json, custom), (encrypt messages aes)
- Message versioning
- cron jobs/schedules, quartz/hangfire
- Polling: poll messages, poll health check. Option for using notify/listen?
- Request/reply
- Support for pgbouncer (transaction mode vs prepared statements)
- Inbox/outbox
- Tenants?
- OpenTelemetry
- Priority queueing
- Message deduplication maybe? Otherwise idempotent, or use sagas instead
- A processor/consume context alternative that returns a message, the framework handles the sending of it, with outbox if configured
    - For example: `IConsumeMessage<TConsumeMessage>`, `IConsumeMessage<TConsumeMessage, TSendMessage>`, `IConsumeMessage<TConsumeMessage, IEnumerable<TSendMessage>>`
```csharp
public interface IConsumeMessage<TConsumeMessage> {
    public async Task Consume(TConsumeMessage message)
}
public interface IConsumeMessage<TConsumeMessage, TSendMessage> {
    public async Task<TSendMessage> Consume(TConsumeMessage message)
}
public interface IConsumeMessage<TConsumeMessage, IEnumerable<TSendMessage>> {
    public async Task<IEnumerable<TSendMessage>> Consume(TConsumeMessage message)
}
```

Post-MVP
- Awesome saga support, MassTransit-esque
- Attachment support (blobs, no storing of files in pg). Compression?

## Recurring (cron) jobs — `Bussig.Quartz`

The optional `Bussig.Quartz` package adds scheduled recurring jobs built on
[Quartz.NET](https://www.quartz-scheduler.net/). Jobs are stored in the Bussig
PostgreSQL database with **clustering enabled**, so each occurrence fires exactly
once across all running instances. The Quartz `qrtz_*` tables are created
automatically (idempotently) on startup in the configured Bussig schema.

A recurring job can either **publish a message** (handled by a regular
`IProcessor<T>`, reusing the retry/lock/concurrency pipeline) or **invoke a
handler** (`IRecurringJob`) directly.

```csharp
builder.Services
    .AddBussig(cfg =>
    {
        // a processor handles the scheduled message like any other message
        cfg.AddProcessor<CleanupProcessor>();
    })
    .AddBussigHostedService()
    .UseNpgsql();

builder.Services.AddBussigQuartz(builder.Configuration, q =>
{
    // (a) publish a message on a schedule
    q.AddRecurringMessage<CleanupMessage>(name: "cleanup", defaultCron: "0 0 * * * ?");

    // optional factory when the message needs data / DI
    q.AddRecurringMessage<ReportMessage>("report", "0 0 6 * * ?",
        factory: sp => new ReportMessage { RequestedAt = DateTimeOffset.UtcNow });

    // (b) invoke a handler directly
    q.AddRecurringJob<HeartbeatJob>(name: "heartbeat", defaultCron: "0/30 * * * * ?");
});
```

```csharp
sealed class HeartbeatJob(ILogger<HeartbeatJob> logger) : IRecurringJob
{
    public Task RunAsync(RecurringJobContext context, CancellationToken ct = default)
    {
        logger.LogInformation("tick");
        return Task.CompletedTask;
    }
}
```

### Per-environment schedules

The `defaultCron` passed in code is a fallback. The actual schedule is read from
configuration, so it can differ per environment (e.g. run often in Test, rarely
in Prod) without recompiling. Configuration lives under
`Bussig:RecurringJobs:{name}`:

```jsonc
// appsettings.Production.json
{
  "Bussig": {
    "RecurringJobs": {
      "cleanup": { "Cron": "0 0 3 * * ?" },        // 03:00 daily
      "heartbeat": { "Enabled": false }            // disabled in prod
    }
  }
}
```

```jsonc
// appsettings.Test.json
{
  "Bussig": {
    "RecurringJobs": {
      "cleanup": { "Cron": "0/30 * * * * ?" }      // every 30 seconds
    }
  }
}
```

Each job supports `Cron` (overrides the code default), `Enabled` (bool, default
`true`), and `TimeZone` (e.g. `"Europe/Stockholm"`). Schedule changes take effect
on the next application start. Note: a recurring *message* still requires a
matching `IProcessor<TMessage>` registered via `AddBussig`. Clustering relies on
reasonably synchronized clocks across instances.