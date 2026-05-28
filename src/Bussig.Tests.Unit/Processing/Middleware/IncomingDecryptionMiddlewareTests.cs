using Bussig.Abstractions;
using Bussig.Abstractions.Messages;
using Bussig.Abstractions.Middleware;
using Bussig.Abstractions.Options;
using Bussig.Processing.Middleware;
using Moq;

namespace Bussig.Tests.Unit.Processing.Middleware;

public class IncomingDecryptionMiddlewareTests
{
    [Test]
    public async Task InvokeAsync_DecryptsBody_WhenEnvelopeHasEncryption()
    {
        var encryptor = new Mock<IMessageBodyEncryptor>();
        byte[] ciphertext = [0xDE, 0xAD];
        byte[] plaintext = [0x01, 0x02];
        encryptor
            .Setup(e =>
                e.DecryptAsync(
                    ciphertext,
                    It.IsAny<EncryptionMetadata>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(plaintext);

        var middleware = new IncomingDecryptionMiddleware(encryptor.Object);
        var context = CreateContext();
        context.Envelopes = [CreateEnvelope(WithEncryption())];
        context.Bodies = [ciphertext];

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.Bodies[0].SequenceEqual(plaintext)).IsTrue();
    }

    [Test]
    public async Task InvokeAsync_LeavesBodyUntouched_WhenEnvelopeHasNoEncryption()
    {
        var encryptor = new Mock<IMessageBodyEncryptor>();
        byte[] body = [0x01];

        var middleware = new IncomingDecryptionMiddleware(encryptor.Object);
        var context = CreateContext();
        context.Envelopes = [CreateEnvelope(null)];
        context.Bodies = [body];

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.Bodies[0].SequenceEqual(body)).IsTrue();
        encryptor.Verify(
            e =>
                e.DecryptAsync(
                    It.IsAny<byte[]>(),
                    It.IsAny<EncryptionMetadata>(),
                    It.IsAny<CancellationToken>()
                ),
            Times.Never
        );
    }

    [Test]
    public async Task InvokeAsync_DecryptsOnlyEncryptedMessages_InMixedBatch()
    {
        var encryptor = new Mock<IMessageBodyEncryptor>();
        byte[] cipher = [0xCC];
        byte[] plain = [0xAA];
        encryptor
            .Setup(e =>
                e.DecryptAsync(
                    cipher,
                    It.IsAny<EncryptionMetadata>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(plain);

        var middleware = new IncomingDecryptionMiddleware(encryptor.Object);
        var context = CreateContext();
        context.Envelopes = [CreateEnvelope(null), CreateEnvelope(WithEncryption())];
        context.Bodies =
        [
            [0xBB],
            cipher,
        ];

        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.Bodies[0].SequenceEqual(new byte[] { 0xBB })).IsTrue();
        await Assert.That(context.Bodies[1].SequenceEqual(plain)).IsTrue();
    }

    private static EncryptionMetadata WithEncryption() =>
        new()
        {
            Algorithm = "AES-256-GCM",
            KeyId = "k1",
            Iv = "iv",
        };

    private static MessageEnvelope CreateEnvelope(EncryptionMetadata? encryption) =>
        new()
        {
            MessageId = Guid.NewGuid(),
            SentAt = DateTimeOffset.UtcNow,
            MessageTypes = ["urn:message:TestMessage"],
            ContentType = "application/json",
            Encryption = encryption,
        };

    private static MessageContext CreateContext() =>
        new()
        {
            Messages = [],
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

    private sealed class TestMessage : IMessage { }
}
