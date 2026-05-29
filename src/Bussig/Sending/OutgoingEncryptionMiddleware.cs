using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;
using Microsoft.Extensions.DependencyInjection;

namespace Bussig.Sending;

/// <summary>
/// Encrypts the serialized body and records the encryption metadata on the envelope. Runs after
/// body serialization and before envelope serialization so the metadata is captured in the
/// envelope JSON.
/// </summary>
internal sealed class OutgoingEncryptionMiddleware : IOutgoingMessageMiddleware
{
    public async Task InvokeAsync(
        OutgoingMessageContext context,
        OutgoingMessageMiddlewareDelegate nextMiddleware
    )
    {
        var encryptor = context.ServiceProvider.GetRequiredService<IMessageBodyEncryptor>();

        var plaintext =
            context.SerializedBody
            ?? throw new InvalidOperationException(
                "SerializedBody must be set before OutgoingEncryptionMiddleware."
            );
        var envelope =
            context.Envelope
            ?? throw new InvalidOperationException(
                "Envelope must be set before OutgoingEncryptionMiddleware."
            );

        var result = await encryptor.EncryptAsync(plaintext, context.CancellationToken);

        context.SerializedBody = result.Ciphertext;
        context.Envelope = envelope with { Encryption = result.Metadata };

        await nextMiddleware(context);
    }
}
