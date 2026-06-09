namespace Bussig.Quartz;

/// <summary>
/// Context passed to an <see cref="IRecurringJob"/> when it is executed.
/// </summary>
public sealed class RecurringJobContext
{
    /// <summary>
    /// The configured name of the recurring job (as supplied to AddRecurringJob).
    /// </summary>
    public required string JobName { get; init; }

    /// <summary>
    /// The scoped service provider for the current job execution.
    /// </summary>
    public required IServiceProvider ServiceProvider { get; init; }

    /// <summary>
    /// The time at which the trigger fired this execution, if available.
    /// </summary>
    public DateTimeOffset? ScheduledFireTime { get; init; }
}
