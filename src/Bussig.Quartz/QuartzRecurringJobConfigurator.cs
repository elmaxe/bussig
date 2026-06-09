using Bussig.Abstractions;
using Bussig.Abstractions.Messages;

namespace Bussig.Quartz;

/// <summary>
/// Fluent builder used to register recurring (cron) jobs with Bussig.
/// </summary>
public sealed class QuartzRecurringJobConfigurator
{
    private readonly List<RecurringJobRegistration> _registrations = [];

    internal IReadOnlyList<RecurringJobRegistration> Registrations => _registrations;

    /// <summary>
    /// Registers a recurring job that publishes <typeparamref name="TMessage"/> to the bus on
    /// the given schedule. The message is handled by the regular processor pipeline, so a
    /// matching <c>IProcessor&lt;TMessage&gt;</c> must also be registered via <c>AddBussig</c>.
    /// </summary>
    /// <param name="name">Unique job name; also the configuration key under Bussig:RecurringJobs.</param>
    /// <param name="defaultCron">Cron expression used when no configuration override is present.</param>
    /// <param name="factory">Optional factory for the message. Defaults to a parameterless instance.</param>
    /// <param name="timeZone">Optional default time zone id (e.g. "Europe/Stockholm").</param>
    public QuartzRecurringJobConfigurator AddRecurringMessage<TMessage>(
        string name,
        string defaultCron,
        Func<IServiceProvider, TMessage>? factory = null,
        string? timeZone = null
    )
        where TMessage : class, IMessage
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultCron);
        EnsureUniqueName(name);

        // Capture the concrete TMessage so the bus routes the message to the correct queue;
        // the bus derives the queue from the generic type argument, not the runtime type.
        Task PublishAsync(IServiceProvider sp, IBus bus, CancellationToken ct)
        {
            var message = factory is null ? Activator.CreateInstance<TMessage>() : factory(sp);
            return bus.SendAsync(message, ct);
        }

        _registrations.Add(
            new RecurringJobRegistration
            {
                Name = name,
                Kind = RecurringJobKind.Message,
                DefaultCron = defaultCron,
                TimeZone = timeZone,
                MessageType = typeof(TMessage),
                PublishAsync = PublishAsync,
            }
        );

        return this;
    }

    /// <summary>
    /// Registers a recurring job that invokes <typeparamref name="TJob"/> directly on the given
    /// schedule. The job is resolved from a DI scope per execution.
    /// </summary>
    /// <param name="name">Unique job name; also the configuration key under Bussig:RecurringJobs.</param>
    /// <param name="defaultCron">Cron expression used when no configuration override is present.</param>
    /// <param name="timeZone">Optional default time zone id (e.g. "Europe/Stockholm").</param>
    public QuartzRecurringJobConfigurator AddRecurringJob<TJob>(
        string name,
        string defaultCron,
        string? timeZone = null
    )
        where TJob : class, IRecurringJob
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultCron);
        EnsureUniqueName(name);

        _registrations.Add(
            new RecurringJobRegistration
            {
                Name = name,
                Kind = RecurringJobKind.Handler,
                DefaultCron = defaultCron,
                TimeZone = timeZone,
                HandlerType = typeof(TJob),
            }
        );

        return this;
    }

    private void EnsureUniqueName(string name)
    {
        if (_registrations.Any(r => string.Equals(r.Name, name, StringComparison.Ordinal)))
        {
            throw new ArgumentException(
                $"A recurring job named '{name}' has already been registered.",
                nameof(name)
            );
        }
    }
}
