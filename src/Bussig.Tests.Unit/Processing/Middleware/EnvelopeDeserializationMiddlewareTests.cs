using System.Text.Json;
using Bussig.Abstractions;
using Bussig.Abstractions.Messages;
using Bussig.Abstractions.Middleware;
using Bussig.Abstractions.Options;
using Bussig.Processing.Middleware;
using Bussig.Serialization;

namespace Bussig.Tests.Unit.Processing.Middleware;

public class EnvelopeDeserializationMiddlewareTests
{
    [Test]
    public async Task InvokeAsync_ParsesEnvelopesForAllMessages()
    {
        var middleware = new EnvelopeDeserializationMiddleware();

        var envelope1 = CreateEnvelope(Guid.NewGuid());
        var envelope2 = CreateEnvelope(Guid.NewGuid());
        var context = CreateContext([
            CreateIncomingMessage(envelope1),
            CreateIncomingMessage(envelope2),
        ]);

        var nextCalled = false;
        await middleware.InvokeAsync(
            context,
            _ =>
            {
                nextCalled = true;
                return Task.CompletedTask;
            }
        );

        await Assert.That(context.Envelopes).IsNotNull();
        await Assert.That(context.Envelopes!.Count).IsEqualTo(2);
        await Assert.That(context.Envelopes[0].MessageId).IsEqualTo(envelope1.MessageId);
        await Assert.That(context.Envelopes[1].MessageId).IsEqualTo(envelope2.MessageId);
        await Assert.That(context.Bodies).IsNotNull();
        await Assert.That(context.Bodies!.Count).IsEqualTo(2);
        await Assert.That(nextCalled).IsTrue();
    }

    [Test]
    public async Task InvokeAsync_PopulatesDeliveryInfos()
    {
        var middleware = new EnvelopeDeserializationMiddleware();

        var message1 = CreateIncomingMessage(CreateEnvelope(Guid.NewGuid())) with
        {
            DeliveryCount = 1,
            MaxDeliveryCount = 5,
        };
        var message2 = CreateIncomingMessage(CreateEnvelope(Guid.NewGuid())) with
        {
            DeliveryCount = 2,
            MaxDeliveryCount = 10,
        };
        var context = CreateContext([message1, message2]);

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.DeliveryInfos!.Count).IsEqualTo(2);
        await Assert.That(context.DeliveryInfos[0].DeliveryCount).IsEqualTo(1);
        await Assert.That(context.DeliveryInfos[1].DeliveryCount).IsEqualTo(2);
    }

    [Test]
    public async Task InvokeAsync_RoundTripsAllEnvelopeFields()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var messageId = Guid.NewGuid();
        var correlationId = Guid.NewGuid();
        var sentAt = DateTimeOffset.UtcNow.AddMinutes(-10);
        var envelope = new MessageEnvelope
        {
            MessageId = messageId,
            SentAt = sentAt,
            MessageTypes = ["urn:message:MyNs:MyMessage", "urn:message:MyNs:IMyEvent"],
            ContentType = "application/json",
            CorrelationId = correlationId,
            Encryption = new EncryptionMetadata
            {
                Algorithm = "AES-256-GCM",
                KeyId = "key-2026-05",
                Iv = "AAAAAAAAAAAAAAAA",
                AuthTag = "BBBBBBBBBBBBBBBB",
            },
            Headers = new Dictionary<string, string>
            {
                ["tenant"] = "acme",
                ["x-trace-id"] = "abc-123",
            },
        };

        var context = CreateContext([CreateIncomingMessage(envelope)]);
        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        var parsed = context.Envelopes![0];
        await Assert.That(parsed.MessageId).IsEqualTo(messageId);
        await Assert.That(parsed.SentAt).IsEqualTo(sentAt);
        await Assert.That(parsed.MessageTypes.Count).IsEqualTo(2);
        await Assert.That(parsed.ContentType).IsEqualTo("application/json");
        await Assert.That(parsed.CorrelationId).IsEqualTo(correlationId);
        await Assert.That(parsed.Encryption!.Algorithm).IsEqualTo("AES-256-GCM");
        await Assert.That(parsed.Encryption.KeyId).IsEqualTo("key-2026-05");
        await Assert.That(parsed.Encryption.Iv).IsEqualTo("AAAAAAAAAAAAAAAA");
        await Assert.That(parsed.Encryption.AuthTag).IsEqualTo("BBBBBBBBBBBBBBBB");
        await Assert.That(parsed.Headers["tenant"]).IsEqualTo("acme");
        await Assert.That(parsed.Headers["x-trace-id"]).IsEqualTo("abc-123");
    }

    [Test]
    public async Task InvokeAsync_LeavesEncryptionNull_WhenNotSet()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var context = CreateContext([CreateIncomingMessage(CreateEnvelope(Guid.NewGuid()))]);

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.Envelopes![0].Encryption).IsNull();
    }

    [Test]
    public async Task InvokeAsync_ThrowsJsonException_OnMalformedEnvelope()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var context = CreateContext([CreateIncomingMessageRaw(Guid.NewGuid(), "not-valid-json")]);

        await Assert
            .That(async () => await middleware.InvokeAsync(context, _ => Task.CompletedTask))
            .Throws<JsonException>();
    }

    [Test]
    public async Task InvokeAsync_ThrowsJsonException_OnNullEnvelope()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var context = CreateContext([CreateIncomingMessageRaw(Guid.NewGuid(), null)]);

        await Assert
            .That(async () => await middleware.InvokeAsync(context, _ => Task.CompletedTask))
            .Throws<JsonException>();
    }

    [Test]
    public async Task InvokeAsync_SkipsProcessing_WhenIsHandledIsTrue()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var context = CreateContext([CreateIncomingMessage(CreateEnvelope(Guid.NewGuid()))]);
        context.IsHandled = true;

        var nextCalled = false;
        await middleware.InvokeAsync(
            context,
            _ =>
            {
                nextCalled = true;
                return Task.CompletedTask;
            }
        );

        await Assert.That(context.Envelopes).IsNull();
        await Assert.That(nextCalled).IsTrue();
    }

    [Test]
    public async Task InvokeAsync_ParsesDeliveryHeaders()
    {
        var middleware = new EnvelopeDeserializationMiddleware();
        var deliveryHeadersJson = JsonSerializer.Serialize(
            new Dictionary<string, object> { ["error"] = "previous error" }
        );

        var message = CreateIncomingMessage(CreateEnvelope(Guid.NewGuid())) with
        {
            MessageDeliveryHeaders = deliveryHeadersJson,
        };
        var context = CreateContext([message]);

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert
            .That(context.DeliveryInfos![0].DeliveryHeaders!["error"])
            .IsEqualTo("previous error");
    }

    private static MessageEnvelope CreateEnvelope(Guid messageId) =>
        new()
        {
            MessageId = messageId,
            SentAt = DateTimeOffset.UtcNow,
            MessageTypes = ["urn:message:TestMessage"],
            ContentType = "application/json",
        };

    private static IncomingMessage CreateIncomingMessage(MessageEnvelope envelope)
    {
        var json = JsonSerializer.Serialize(envelope, EnvelopeJson.Options);
        return CreateIncomingMessageRaw(envelope.MessageId, json);
    }

    private static IncomingMessage CreateIncomingMessageRaw(Guid messageId, string? envelopeJson) =>
        new()
        {
            MessageId = messageId,
            MessageDeliveryId = 1,
            LockId = Guid.NewGuid(),
            Body = [],
            Envelope = envelopeJson,
            MessageDeliveryHeaders = null,
            DeliveryCount = 1,
            MaxDeliveryCount = 5,
            MessageVersion = 1,
            EnqueuedAt = DateTimeOffset.UtcNow,
            LastDeliveredAt = null,
            VisibleAt = DateTimeOffset.UtcNow,
            ExpirationTime = null,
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

    private sealed class TestMessage : IMessage
    {
        public string? Value { get; init; }
    }
}
