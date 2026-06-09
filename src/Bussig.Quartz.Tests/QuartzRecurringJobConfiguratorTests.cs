using Bussig.Abstractions;
using Bussig.Abstractions.Messages;
using Moq;

namespace Bussig.Quartz.Tests;

public class QuartzRecurringJobConfiguratorTests
{
    [MessageMapping("quartz-test-message")]
    private sealed record TestMessage : IMessage
    {
        public string? Source { get; init; }
    }

    private sealed class TestJob : IRecurringJob
    {
        public Task RunAsync(RecurringJobContext context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    [Test]
    public async Task AddRecurringMessage_RegistersMessageJob()
    {
        var configurator = new QuartzRecurringJobConfigurator();

        configurator.AddRecurringMessage<TestMessage>("cleanup", "0 0 * * * ?");

        var registration = configurator.Registrations.Single();
        await Assert.That(registration.Name).IsEqualTo("cleanup");
        await Assert.That(registration.Kind).IsEqualTo(RecurringJobKind.Message);
        await Assert.That(registration.DefaultCron).IsEqualTo("0 0 * * * ?");
        await Assert.That(registration.MessageType).IsEqualTo(typeof(TestMessage));
        await Assert.That(registration.PublishAsync).IsNotNull();
        await Assert.That(registration.HandlerType).IsNull();
    }

    [Test]
    public async Task AddRecurringJob_RegistersHandlerJob()
    {
        var configurator = new QuartzRecurringJobConfigurator();

        configurator.AddRecurringJob<TestJob>("heartbeat", "0/30 * * * * ?", "Europe/Stockholm");

        var registration = configurator.Registrations.Single();
        await Assert.That(registration.Kind).IsEqualTo(RecurringJobKind.Handler);
        await Assert.That(registration.HandlerType).IsEqualTo(typeof(TestJob));
        await Assert.That(registration.TimeZone).IsEqualTo("Europe/Stockholm");
        await Assert.That(registration.PublishAsync).IsNull();
    }

    [Test]
    public async Task AddRecurringMessage_DefaultFactory_PublishesParameterlessInstance()
    {
        var configurator = new QuartzRecurringJobConfigurator();
        configurator.AddRecurringMessage<TestMessage>("cleanup", "0 0 * * * ?");
        var registration = configurator.Registrations.Single();

        var busMock = new Mock<IBus>();
        TestMessage? captured = null;
        busMock
            .Setup(b => b.SendAsync(It.IsAny<TestMessage>(), It.IsAny<CancellationToken>()))
            .Callback<TestMessage, CancellationToken>((m, _) => captured = m)
            .Returns(Task.CompletedTask);

        await registration.PublishAsync!(Mock.Of<IServiceProvider>(), busMock.Object, default);

        await Assert.That(captured).IsNotNull();
        await Assert.That(captured!.Source).IsNull();
        busMock.Verify(
            b => b.SendAsync(It.IsAny<TestMessage>(), It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Test]
    public async Task AddRecurringMessage_CustomFactory_IsUsed()
    {
        var configurator = new QuartzRecurringJobConfigurator();
        configurator.AddRecurringMessage<TestMessage>(
            "cleanup",
            "0 0 * * * ?",
            factory: _ => new TestMessage { Source = "factory" }
        );
        var registration = configurator.Registrations.Single();

        var busMock = new Mock<IBus>();
        TestMessage? captured = null;
        busMock
            .Setup(b => b.SendAsync(It.IsAny<TestMessage>(), It.IsAny<CancellationToken>()))
            .Callback<TestMessage, CancellationToken>((m, _) => captured = m)
            .Returns(Task.CompletedTask);

        await registration.PublishAsync!(Mock.Of<IServiceProvider>(), busMock.Object, default);

        await Assert.That(captured!.Source).IsEqualTo("factory");
    }

    [Test]
    public async Task AddRecurringMessage_DuplicateName_Throws()
    {
        var configurator = new QuartzRecurringJobConfigurator();
        configurator.AddRecurringMessage<TestMessage>("dup", "0 0 * * * ?");

        await Assert.ThrowsAsync<ArgumentException>(() =>
        {
            configurator.AddRecurringJob<TestJob>("dup", "0 0 * * * ?");
            return Task.CompletedTask;
        });
    }
}
