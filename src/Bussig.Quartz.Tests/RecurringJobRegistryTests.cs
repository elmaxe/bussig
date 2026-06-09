namespace Bussig.Quartz.Tests;

public class RecurringJobRegistryTests
{
    private static RecurringJobRegistration Reg(string name) =>
        new()
        {
            Name = name,
            Kind = RecurringJobKind.Handler,
            DefaultCron = "0 0 * * * ?",
        };

    [Test]
    public async Task TryGet_ReturnsRegistration_WhenPresent()
    {
        var registry = new RecurringJobRegistry([Reg("a"), Reg("b")]);

        var found = registry.TryGet("b", out var registration);

        await Assert.That(found).IsTrue();
        await Assert.That(registration.Name).IsEqualTo("b");
    }

    [Test]
    public async Task TryGet_ReturnsFalse_WhenAbsent()
    {
        var registry = new RecurringJobRegistry([Reg("a")]);

        var found = registry.TryGet("missing", out _);

        await Assert.That(found).IsFalse();
    }
}
