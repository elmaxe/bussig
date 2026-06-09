namespace Bussig.Quartz;

/// <summary>
/// A recurring job whose <see cref="RunAsync"/> method is invoked directly on a
/// cron schedule. The job is resolved from a dependency-injection scope per
/// execution, so it may depend on scoped services (including <see cref="Abstractions.IBus"/>).
/// </summary>
public interface IRecurringJob
{
    Task RunAsync(RecurringJobContext context, CancellationToken cancellationToken = default);
}
