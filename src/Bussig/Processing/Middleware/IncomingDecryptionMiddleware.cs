using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;

namespace Bussig.Processing.Middleware;

/// <summary>
/// Decrypts each message body whose envelope carries <see cref="MessageEnvelope.Encryption"/>
/// metadata. Runs after <see cref="EnvelopeDeserializationMiddleware"/> and before
/// <see cref="BodyDeserializationMiddleware"/> so the body deserializer sees plaintext bytes.
/// </summary>
internal sealed class IncomingDecryptionMiddleware : IMessageMiddleware
{
    private readonly IMessageBodyEncryptor _encryptor;

    public IncomingDecryptionMiddleware(IMessageBodyEncryptor encryptor)
    {
        _encryptor = encryptor;
    }

    public async Task InvokeAsync(MessageContext context, MessageMiddlewareDelegate nextMiddleware)
    {
        if (context.IsHandled || context.Envelopes is null || context.Bodies is null)
        {
            await nextMiddleware(context);
            return;
        }

        for (var i = 0; i < context.Envelopes.Count; i++)
        {
            var encryption = context.Envelopes[i].Encryption;
            if (encryption is null)
            {
                continue;
            }

            context.Bodies[i] = await _encryptor.DecryptAsync(
                context.Bodies[i],
                encryption,
                context.CancellationToken
            );
        }

        await nextMiddleware(context);
    }
}
