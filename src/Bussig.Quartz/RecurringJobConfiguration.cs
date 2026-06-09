using Microsoft.Extensions.Configuration;

namespace Bussig.Quartz;

/// <summary>
/// Resolves the per-job, per-environment schedule from configuration, falling back to the
/// values supplied in code. Configuration lives under <c>Bussig:RecurringJobs:{name}</c>:
/// <list type="bullet">
///   <item><c>Cron</c> — overrides the code-supplied default cron expression.</item>
///   <item><c>Enabled</c> — bool, defaults to <c>true</c>; when false the job is not scheduled.</item>
///   <item><c>TimeZone</c> — overrides the code-supplied time zone id.</item>
/// </list>
/// </summary>
internal sealed record ResolvedRecurringJob(string Cron, bool Enabled, string? TimeZone);

internal static class RecurringJobConfiguration
{
    public const string SectionPath = "Bussig:RecurringJobs";

    public static ResolvedRecurringJob Resolve(
        IConfiguration configuration,
        RecurringJobRegistration registration
    )
    {
        var section = configuration.GetSection($"{SectionPath}:{registration.Name}");

        var cron = section["Cron"];
        if (string.IsNullOrWhiteSpace(cron))
        {
            cron = registration.DefaultCron;
        }

        var enabled = true;
        var enabledValue = section["Enabled"];
        if (!string.IsNullOrWhiteSpace(enabledValue) && bool.TryParse(enabledValue, out var parsed))
        {
            enabled = parsed;
        }

        var timeZone = section["TimeZone"];
        if (string.IsNullOrWhiteSpace(timeZone))
        {
            timeZone = registration.TimeZone;
        }

        return new ResolvedRecurringJob(cron, enabled, timeZone);
    }
}
