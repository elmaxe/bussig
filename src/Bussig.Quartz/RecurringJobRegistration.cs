using Bussig.Abstractions;

namespace Bussig.Quartz;

/// <summary>
/// Identifies what a recurring job does when its cron trigger fires.
/// </summary>
public enum RecurringJobKind
{
    /// <summary>Publishes a message to the bus, handled by an existing processor.</summary>
    Message,

    /// <summary>Invokes an <see cref="IRecurringJob"/> handler directly.</summary>
    Handler,
}

/// <summary>
/// A single recurring job definition collected by <see cref="QuartzRecurringJobConfigurator"/>.
/// </summary>
public sealed record RecurringJobRegistration
{
    /// <summary>The unique name of the job. Used as the Quartz job key and config key.</summary>
    public required string Name { get; init; }

    /// <summary>Whether the job publishes a message or invokes a handler.</summary>
    public required RecurringJobKind Kind { get; init; }

    /// <summary>The cron expression used when no override is supplied via configuration.</summary>
    public required string DefaultCron { get; init; }

    /// <summary>The optional default time zone id (e.g. "Europe/Stockholm").</summary>
    public string? TimeZone { get; init; }

    /// <summary>For <see cref="RecurringJobKind.Handler"/>: the <see cref="IRecurringJob"/> type.</summary>
    public Type? HandlerType { get; init; }

    /// <summary>For <see cref="RecurringJobKind.Message"/>: the concrete message type (for diagnostics).</summary>
    public Type? MessageType { get; init; }

    /// <summary>
    /// For <see cref="RecurringJobKind.Message"/>: publishes the message to the bus. Captures the
    /// concrete message type so the bus routes it to the correct queue (the bus derives the queue
    /// from the generic type argument, not the runtime type).
    /// </summary>
    public Func<IServiceProvider, IBus, CancellationToken, Task>? PublishAsync { get; init; }
}
