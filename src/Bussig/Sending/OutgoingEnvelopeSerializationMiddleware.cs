using System.Text.Json;
using Bussig.Abstractions.Middleware;
using Bussig.Serialization;

namespace Bussig.Sending;

/// <summary>
/// Serializes the <see cref="OutgoingMessageContext.Envelope"/> record to its JSON wire form.
/// Runs after body serialization (and any encryption middleware) so the envelope captures every
/// mutation made earlier in the pipeline.
/// </summary>
internal sealed class OutgoingEnvelopeSerializationMiddleware : IOutgoingMessageMiddleware
{
    public Task InvokeAsync(
        OutgoingMessageContext context,
        OutgoingMessageMiddlewareDelegate nextMiddleware
    )
    {
        var envelope =
            context.Envelope
            ?? throw new InvalidOperationException(
                "Envelope must be set before OutgoingEnvelopeSerializationMiddleware."
            );

        context.EnvelopeJson = JsonSerializer.Serialize(envelope, EnvelopeJson.Options);
        return nextMiddleware(context);
    }
}
