using Bussig.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Quartz;

namespace Bussig.Quartz;

/// <summary>
/// The single Quartz job that backs every recurring job. Quartz resolves it from a fresh
/// DI scope per execution, so <see cref="_serviceProvider"/> is the scoped provider. The job
/// looks up its definition by name and either publishes a message or invokes a handler.
/// </summary>
[DisallowConcurrentExecution]
internal sealed class BussigRecurringJob : IJob
{
    private readonly IServiceProvider _serviceProvider;
    private readonly RecurringJobRegistry _registry;
    private readonly ILogger<BussigRecurringJob> _logger;

    public BussigRecurringJob(
        IServiceProvider serviceProvider,
        RecurringJobRegistry registry,
        ILogger<BussigRecurringJob> logger
    )
    {
        _serviceProvider = serviceProvider;
        _registry = registry;
        _logger = logger;
    }

    public async Task Execute(IJobExecutionContext context)
    {
        var name = context.JobDetail.Key.Name;

        if (!_registry.TryGet(name, out var registration))
        {
            _logger.LogWarning(
                "Recurring job '{JobName}' fired but has no registration; skipping.",
                name
            );
            return;
        }

        var cancellationToken = context.CancellationToken;

        try
        {
            switch (registration.Kind)
            {
                case RecurringJobKind.Message:
                    var bus = _serviceProvider.GetRequiredService<IBus>();
                    await registration.PublishAsync!(_serviceProvider, bus, cancellationToken);
                    _logger.LogDebug(
                        "Recurring job '{JobName}' published {MessageType}.",
                        name,
                        registration.MessageType?.Name
                    );
                    break;

                case RecurringJobKind.Handler:
                    var job = (IRecurringJob)
                        _serviceProvider.GetRequiredService(registration.HandlerType!);
                    var jobContext = new RecurringJobContext
                    {
                        JobName = name,
                        ServiceProvider = _serviceProvider,
                        ScheduledFireTime = context.ScheduledFireTimeUtc,
                    };
                    await job.RunAsync(jobContext, cancellationToken);
                    _logger.LogDebug("Recurring job '{JobName}' handler completed.", name);
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Recurring job '{JobName}' failed.", name);
            // Surface to Quartz so misfire/recovery semantics apply.
            throw new JobExecutionException(ex);
        }
    }
}
