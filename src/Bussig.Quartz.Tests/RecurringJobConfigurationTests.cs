using Microsoft.Extensions.Configuration;

namespace Bussig.Quartz.Tests;

public class RecurringJobConfigurationTests
{
    private static RecurringJobRegistration Registration(string? timeZone = null) =>
        new()
        {
            Name = "cleanup",
            Kind = RecurringJobKind.Handler,
            DefaultCron = "0 0 * * * ?",
            TimeZone = timeZone,
        };

    private static IConfiguration Config(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    [Test]
    public async Task Resolve_NoConfig_UsesCodeDefaults()
    {
        var resolved = RecurringJobConfiguration.Resolve(Config([]), Registration("UTC"));

        await Assert.That(resolved.Cron).IsEqualTo("0 0 * * * ?");
        await Assert.That(resolved.Enabled).IsTrue();
        await Assert.That(resolved.TimeZone).IsEqualTo("UTC");
    }

    [Test]
    public async Task Resolve_ConfigCron_OverridesDefault()
    {
        var config = Config(
            new() { ["Bussig:RecurringJobs:cleanup:Cron"] = "0/10 * * * * ?" }
        );

        var resolved = RecurringJobConfiguration.Resolve(config, Registration());

        await Assert.That(resolved.Cron).IsEqualTo("0/10 * * * * ?");
    }

    [Test]
    public async Task Resolve_EnabledFalse_IsParsed()
    {
        var config = Config(new() { ["Bussig:RecurringJobs:cleanup:Enabled"] = "false" });

        var resolved = RecurringJobConfiguration.Resolve(config, Registration());

        await Assert.That(resolved.Enabled).IsFalse();
    }

    [Test]
    public async Task Resolve_ConfigTimeZone_OverridesDefault()
    {
        var config = Config(
            new() { ["Bussig:RecurringJobs:cleanup:TimeZone"] = "Europe/Stockholm" }
        );

        var resolved = RecurringJobConfiguration.Resolve(config, Registration("UTC"));

        await Assert.That(resolved.TimeZone).IsEqualTo("Europe/Stockholm");
    }
}
