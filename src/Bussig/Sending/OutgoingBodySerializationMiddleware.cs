using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;
using Microsoft.Extensions.DependencyInjection;
using SecurityDriven;

namespace Bussig.Sending;

/// <summary>
/// Serializes the message body using the default <see cref="IMessageSerializer"/> and constructs
/// the <see cref="MessageEnvelope"/> record. Envelope JSON serialization happens later, in
/// <see cref="OutgoingEnvelopeSerializationMiddleware"/>, so that encryption or other middleware
/// can mutate the envelope after this step.
/// </summary>
internal sealed class OutgoingBodySerializationMiddleware : IOutgoingMessageMiddleware
{
    public Task InvokeAsync(
        OutgoingMessageContext context,
        OutgoingMessageMiddlewareDelegate nextMiddleware
    )
    {
        var registry = context.ServiceProvider.GetRequiredService<IMessageSerializerRegistry>();
        var serializer = registry.DefaultSerializer;

        context.SerializedBody = serializer.SerializeToUtf8Bytes(context.Message);

        context.Envelope = new MessageEnvelope
        {
            MessageId = context.Options.MessageId ?? FastGuid.NewPostgreSqlGuid(),
            SentAt = DateTimeOffset.UtcNow,
            MessageTypes = context.MessageTypes,
            ContentType = serializer.ContentType,
            CorrelationId = context.Options.CorrelationId,
            Headers = context.Options.Headers,
        };

        return nextMiddleware(context);
    }
}
