using System.Text.Json;
using Bussig.Abstractions;
using Bussig.Abstractions.Messages;
using Bussig.Abstractions.Middleware;
using Bussig.Abstractions.Options;
using Bussig.Exceptions;
using Bussig.Processing.Middleware;
using Moq;

namespace Bussig.Tests.Unit.Processing.Middleware;

#pragma warning disable CA2263 // Prefer generic overload - mocking non-generic interface method

public class BodyDeserializationMiddlewareTests
{
    [Test]
    public async Task InvokeAsync_DeserializesAllMessages()
    {
        var message1 = new TestMessage { Value = "First" };
        var message2 = new TestMessage { Value = "Second" };
        var body1 = JsonSerializer.SerializeToUtf8Bytes(message1);
        var body2 = JsonSerializer.SerializeToUtf8Bytes(message2);

        var serializer = new Mock<IMessageSerializer>();
        serializer.SetupGet(s => s.ContentType).Returns("application/json");
        serializer.Setup(s => s.Deserialize(body1, typeof(TestMessage))).Returns(message1);
        serializer.Setup(s => s.Deserialize(body2, typeof(TestMessage))).Returns(message2);

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(serializer.Object));

        var context = CreateContext([CreateIncomingMessage(body1), CreateIncomingMessage(body2)]);
        context.Envelopes =
        [
            CreateEnvelope("application/json"),
            CreateEnvelope("application/json"),
        ];
        context.Bodies = [body1, body2];

        var nextCalled = false;

        await middleware.InvokeAsync(
            context,
            _ =>
            {
                nextCalled = true;
                return Task.CompletedTask;
            }
        );

        await Assert.That(context.DeserializedMessages).IsNotNull();
        await Assert.That(context.DeserializedMessages!.Count).IsEqualTo(2);
        await Assert.That(nextCalled).IsTrue();
    }

    [Test]
    public async Task InvokeAsync_UsesSerializerMatchingEnvelopeContentType()
    {
        var message = new TestMessage { Value = "x" };
        var jsonBody = JsonSerializer.SerializeToUtf8Bytes(message);
        byte[] mpBody = [0xDE, 0xAD, 0xBE, 0xEF];

        var jsonSerializer = new Mock<IMessageSerializer>();
        jsonSerializer.SetupGet(s => s.ContentType).Returns("application/json");
        jsonSerializer.Setup(s => s.Deserialize(jsonBody, typeof(TestMessage))).Returns(message);

        var mpSerializer = new Mock<IMessageSerializer>();
        mpSerializer.SetupGet(s => s.ContentType).Returns("application/vnd.bussig+messagepack");
        mpSerializer
            .Setup(s => s.Deserialize(mpBody, typeof(TestMessage)))
            .Returns(new TestMessage { Value = "mp" });

        var registry = new Bussig.Serialization.MessageSerializerRegistry(
            [jsonSerializer.Object, mpSerializer.Object],
            jsonSerializer.Object
        );
        var middleware = new BodyDeserializationMiddleware(registry);

        var context = CreateContext([
            CreateIncomingMessage(jsonBody),
            CreateIncomingMessage(mpBody),
        ]);
        context.Envelopes =
        [
            CreateEnvelope("application/json"),
            CreateEnvelope("application/vnd.bussig+messagepack"),
        ];
        context.Bodies = [jsonBody, mpBody];

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(((TestMessage)context.DeserializedMessages![0]).Value).IsEqualTo("x");
        await Assert.That(((TestMessage)context.DeserializedMessages[1]).Value).IsEqualTo("mp");
    }

    [Test]
    public async Task InvokeAsync_ThrowsUnknownContentTypeException_ForUnregisteredContentType()
    {
        var jsonSerializer = new Mock<IMessageSerializer>();
        jsonSerializer.SetupGet(s => s.ContentType).Returns("application/json");

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(jsonSerializer.Object));

        var context = CreateContext([CreateIncomingMessage([1])]);
        context.Envelopes = [CreateEnvelope("application/protobuf")];
        context.Bodies =
        [
            [1],
        ];

        await Assert
            .That(async () => await middleware.InvokeAsync(context, _ => Task.CompletedTask))
            .Throws<UnknownContentTypeException>();
    }

    [Test]
    public async Task InvokeAsync_ThrowsDeserializationException_WhenDeserializationReturnsNull()
    {
        var serializer = new Mock<IMessageSerializer>();
        serializer.SetupGet(s => s.ContentType).Returns("application/json");
        serializer
            .Setup(s => s.Deserialize(It.IsAny<byte[]>(), typeof(TestMessage)))
            .Returns((object?)null);

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(serializer.Object));

        var context = CreateContext([CreateIncomingMessage([1, 2, 3])]);
        context.Envelopes = [CreateEnvelope("application/json")];
        context.Bodies =
        [
            [1, 2, 3],
        ];

        var ex = await Assert.ThrowsAsync<DeserializationException>(() =>
            middleware.InvokeAsync(context, _ => Task.CompletedTask)
        );

        await Assert.That(ex!.Message).Contains("null");
    }

    [Test]
    public async Task InvokeAsync_WrapsArbitraryExceptionsInDeserializationException()
    {
        var serializer = new Mock<IMessageSerializer>();
        serializer.SetupGet(s => s.ContentType).Returns("application/json");
        serializer
            .Setup(s => s.Deserialize(It.IsAny<byte[]>(), typeof(TestMessage)))
            .Throws(new JsonException("Invalid JSON"));

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(serializer.Object));

        var context = CreateContext([CreateIncomingMessage([1, 2, 3])]);
        context.Envelopes = [CreateEnvelope("application/json")];
        context.Bodies =
        [
            [1, 2, 3],
        ];

        var ex = await Assert.ThrowsAsync<DeserializationException>(() =>
            middleware.InvokeAsync(context, _ => Task.CompletedTask)
        );

        await Assert.That(ex!.InnerException).IsTypeOf<JsonException>();
    }

    [Test]
    public async Task InvokeAsync_SkipsProcessing_WhenIsHandledIsTrue()
    {
        var serializer = new Mock<IMessageSerializer>();
        serializer.SetupGet(s => s.ContentType).Returns("application/json");

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(serializer.Object));

        var context = CreateContext([CreateIncomingMessage([])]);
        context.IsHandled = true;

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        serializer.Verify(s => s.Deserialize(It.IsAny<byte[]>(), It.IsAny<Type>()), Times.Never);
        await Assert.That(context.DeserializedMessages).IsNull();
    }

    [Test]
    public async Task InvokeAsync_SkipsProcessing_WhenEnvelopesIsNull()
    {
        var serializer = new Mock<IMessageSerializer>();
        serializer.SetupGet(s => s.ContentType).Returns("application/json");

        var middleware = new BodyDeserializationMiddleware(CreateRegistry(serializer.Object));

        var context = CreateContext([CreateIncomingMessage([])]);

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        serializer.Verify(s => s.Deserialize(It.IsAny<byte[]>(), It.IsAny<Type>()), Times.Never);
        await Assert.That(context.DeserializedMessages).IsNull();
    }

    private static Bussig.Serialization.MessageSerializerRegistry CreateRegistry(
        IMessageSerializer serializer
    ) => new([serializer], serializer);

    private static MessageEnvelope CreateEnvelope(string contentType) =>
        new()
        {
            MessageId = Guid.NewGuid(),
            SentAt = DateTimeOffset.UtcNow,
            MessageTypes = ["urn:message:TestMessage"],
            ContentType = contentType,
        };

    private static MessageContext CreateContext(IReadOnlyList<IncomingMessage> messages) =>
        new()
        {
            Messages = messages,
            QueueName = "test-queue",
            ProcessorType = typeof(object),
            MessageType = typeof(TestMessage),
            Options = new ProcessorOptions(),
            ServiceProvider = null!,
            CancellationToken = CancellationToken.None,
            IsBatchProcessor = false,
            CompleteAllAsync = () => Task.CompletedTask,
            AbandonAllAsync = (_, _, _, _) => Task.CompletedTask,
        };

    private static IncomingMessage CreateIncomingMessage(byte[] body) =>
        new()
        {
            MessageId = Guid.NewGuid(),
            MessageDeliveryId = 1,
            LockId = Guid.NewGuid(),
            Body = body,
            Envelope = null,
            MessageDeliveryHeaders = null,
            DeliveryCount = 1,
            MaxDeliveryCount = 5,
            MessageVersion = 1,
            EnqueuedAt = DateTimeOffset.UtcNow,
            LastDeliveredAt = null,
            VisibleAt = DateTimeOffset.UtcNow,
            ExpirationTime = null,
        };

    private sealed class TestMessage : IMessage
    {
        public string? Value { get; init; }
    }
}
