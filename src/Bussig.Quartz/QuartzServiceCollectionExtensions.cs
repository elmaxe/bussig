using Bussig.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Quartz;

namespace Bussig.Quartz;

public static class QuartzServiceCollectionExtensions
{
    private const string JobGroup = "bussig-recurring";

    /// <summary>
    /// Adds Quartz-backed recurring (cron) jobs to Bussig. Jobs are stored in the Bussig
    /// PostgreSQL database with clustering enabled, so each occurrence fires exactly once across
    /// all running instances. Schedules are read from configuration per job (allowing different
    /// cadences per environment) under <c>Bussig:RecurringJobs:{name}</c>.
    /// </summary>
    public static IServiceCollection AddBussigQuartz(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<QuartzRecurringJobConfigurator> configure
    )
    {
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(configure);

        var configurator = new QuartzRecurringJobConfigurator();
        configure(configurator);
        var registrations = configurator.Registrations;

        // Registry so the runtime job can resolve its definition by name.
        services.AddSingleton(new RecurringJobRegistry(registrations));

        // Register handler types so they can be resolved per execution from the DI scope.
        foreach (var registration in registrations)
        {
            if (registration.Kind == RecurringJobKind.Handler && registration.HandlerType is not null)
            {
                services.AddScoped(registration.HandlerType);
            }
        }

        // Ensure the Quartz tables exist before the scheduler starts.
        services.AddHostedService<QuartzSchemaMigrator>();

        services.AddQuartz(q =>
        {
            // Unique instance id per node; clustering requires the shared scheduler name.
            q.SchedulerId = "AUTO";

            q.UsePersistentStore(store =>
            {
                store.UseProperties = true;
                store.UseClustering(_ => { });
                store.UsePostgres(ado =>
                {
                    // The real connection string is injected below via QuartzOptions so the
                    // Bussig PostgresSettings can be resolved lazily from DI (avoids building a
                    // throwaway service provider here).
                    ado.ConnectionString = "Host=localhost";
                    ado.TablePrefix = "qrtz_";
                });
                store.UseSystemTextJsonSerializer(_ => { });
            });

            foreach (var registration in registrations)
            {
                var resolved = RecurringJobConfiguration.Resolve(configuration, registration);
                if (!resolved.Enabled)
                {
                    continue;
                }

                var jobKey = new JobKey(registration.Name, JobGroup);
                q.AddJob<BussigRecurringJob>(j => j.WithIdentity(jobKey).StoreDurably(true));

                q.AddTrigger(t =>
                {
                    t.ForJob(jobKey)
                        .WithIdentity($"{registration.Name}-trigger", JobGroup)
                        .WithCronSchedule(
                            resolved.Cron,
                            cron =>
                            {
                                if (!string.IsNullOrWhiteSpace(resolved.TimeZone))
                                {
                                    cron.InTimeZone(
                                        TimeZoneInfo.FindSystemTimeZoneById(resolved.TimeZone)
                                    );
                                }
                            }
                        );
                });
            }
        });

        services.AddQuartzHostedService(options =>
        {
            options.WaitForJobsToComplete = true;
        });

        // Inject the Bussig connection string into the Quartz ADO data source lazily, so the
        // configured PostgresSettings (including any post-configuration) are honoured. Quartz
        // uses its own connections, so the search path must be included to find the qrtz_ tables.
        services
            .AddOptions<QuartzOptions>()
            .Configure<IOptions<PostgresSettings>>(
                (quartz, postgres) =>
                {
                    var settings = postgres.Value;
                    quartz["quartz.dataSource.default.connectionString"] =
                        new Npgsql.NpgsqlConnectionStringBuilder(settings.ConnectionString)
                        {
                            SearchPath = settings.Schema,
                        }.ToString();
                }
            );

        return services;
    }
}
