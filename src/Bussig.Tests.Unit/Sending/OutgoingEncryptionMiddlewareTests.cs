using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;
using Bussig.Sending;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace Bussig.Tests.Unit.Sending;

public class OutgoingEncryptionMiddlewareTests
{
    [Test]
    public async Task InvokeAsync_EncryptsBodyAndPopulatesEnvelopeMetadata()
    {
        byte[] plaintext = [0x01];
        byte[] ciphertext = [0xFF];
        var metadata = new EncryptionMetadata
        {
            Algorithm = "AES-256-GCM",
            KeyId = "k1",
            Iv = "iv",
        };

        var encryptor = new Mock<IMessageBodyEncryptor>();
        encryptor
            .Setup(e => e.EncryptAsync(plaintext, It.IsAny<CancellationToken>()))
            .ReturnsAsync(
                new MessageEncryptionResult { Ciphertext = ciphertext, Metadata = metadata }
            );

        var services = new ServiceCollection();
        services.AddSingleton(encryptor.Object);
        var sp = services.BuildServiceProvider();

        var context = new OutgoingMessageContext
        {
            Message = new object(),
            MessageType = typeof(object),
            Options = new MessageSendOptions(),
            QueueName = "q",
            MessageTypes = ["q"],
            ServiceProvider = sp,
            CancellationToken = CancellationToken.None,
            SerializedBody = plaintext,
            Envelope = new MessageEnvelope
            {
                MessageId = Guid.NewGuid(),
                SentAt = DateTimeOffset.UtcNow,
                MessageTypes = ["q"],
                ContentType = "application/json",
            },
        };

        var middleware = new OutgoingEncryptionMiddleware();
        await middleware.InvokeAsync(context, _ => Task.CompletedTask);

        await Assert.That(context.SerializedBody!.SequenceEqual(ciphertext)).IsTrue();
        await Assert.That(context.Envelope!.Encryption).IsEqualTo(metadata);
    }
}
