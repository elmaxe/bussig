using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;
using Bussig.Exceptions;

namespace Bussig.Processing.Middleware;

/// <summary>
/// Deserializes each message body using the <see cref="IMessageSerializer"/> matching the
/// envelope's <see cref="MessageEnvelope.ContentType"/>. Must run after
/// <see cref="EnvelopeDeserializationMiddleware"/> (which sets <see cref="MessageContext.Envelopes"/>
/// and <see cref="MessageContext.Bodies"/>).
/// </summary>
internal sealed class BodyDeserializationMiddleware : IMessageMiddleware
{
    private readonly IMessageSerializerRegistry _registry;

    public BodyDeserializationMiddleware(IMessageSerializerRegistry registry)
    {
        _registry = registry;
    }

    public async Task InvokeAsync(MessageContext context, MessageMiddlewareDelegate nextMiddleware)
    {
        if (context.IsHandled || context.Envelopes is null || context.Bodies is null)
        {
            await nextMiddleware(context);
            return;
        }

        var deserializedMessages = new List<object>(context.Messages.Count);

        for (var i = 0; i < context.Messages.Count; i++)
        {
            var envelope = context.Envelopes[i];
            var serializer = _registry.Resolve(envelope.ContentType);

            try
            {
                var body = serializer.Deserialize(context.Bodies[i], context.MessageType);

                if (body is null)
                {
                    throw new DeserializationException("Message body deserialized to null");
                }

                deserializedMessages.Add(body);
            }
            catch (Exception ex) when (ex is not DeserializationException)
            {
                throw new DeserializationException(ex.Message, ex);
            }
        }

        context.DeserializedMessages = deserializedMessages;
        await nextMiddleware(context);
    }
}
