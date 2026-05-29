using System.Text.Json;
using Bussig.Abstractions;
using Bussig.Abstractions.Middleware;
using Bussig.Serialization;

namespace Bussig.Processing.Middleware;

/// <summary>
/// Parses each incoming message's envelope JSON and delivery metadata, populating
/// <see cref="MessageContext.Envelopes"/>, <see cref="MessageContext.DeliveryInfos"/>, and
/// <see cref="MessageContext.Bodies"/>. Runs first on the receive side so subsequent middleware
/// (decryption, body deserialization, attachments) can read the parsed envelope.
/// </summary>
internal sealed class EnvelopeDeserializationMiddleware : IMessageMiddleware
{
    private static readonly JsonSerializerOptions DeliveryHeaderJsonOptions = new(
        JsonSerializerDefaults.Web
    );

    public async Task InvokeAsync(MessageContext context, MessageMiddlewareDelegate nextMiddleware)
    {
        if (context.IsHandled)
        {
            await nextMiddleware(context);
            return;
        }

        var envelopes = new List<MessageEnvelope>(context.Messages.Count);
        var deliveryInfos = new List<DeliveryInfo>(context.Messages.Count);
        var bodies = new List<byte[]>(context.Messages.Count);

        foreach (var message in context.Messages)
        {
            var envelope =
                JsonSerializer.Deserialize<MessageEnvelope>(
                    message.Envelope ?? "",
                    EnvelopeJson.Options
                )
                ?? throw new JsonException(
                    $"Envelope for message {message.MessageId} deserialized to null."
                );

            envelopes.Add(envelope);
            bodies.Add(message.Body);
            deliveryInfos.Add(
                new DeliveryInfo
                {
                    DeliveryCount = message.DeliveryCount,
                    MaxDeliveryCount = message.MaxDeliveryCount,
                    EnqueuedAt = message.EnqueuedAt,
                    LastDeliveredAt = message.LastDeliveredAt,
                    DeliveryHeaders = ParseDeliveryHeaders(message.MessageDeliveryHeaders),
                }
            );
        }

        context.Envelopes = envelopes;
        context.DeliveryInfos = deliveryInfos;
        context.Bodies = bodies;
        await nextMiddleware(context);
    }

    private static Dictionary<string, string>? ParseDeliveryHeaders(string? deliveryHeadersJson)
    {
        if (string.IsNullOrEmpty(deliveryHeadersJson))
        {
            return null;
        }

        var rawHeaders = JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(
            deliveryHeadersJson,
            DeliveryHeaderJsonOptions
        );

        if (rawHeaders is null || rawHeaders.Count == 0)
        {
            return null;
        }

        var headers = new Dictionary<string, string>();
        foreach (var (key, value) in rawHeaders)
        {
            headers[key] = value.ValueKind switch
            {
                JsonValueKind.String => value.GetString() ?? string.Empty,
                JsonValueKind.Number => value.GetRawText(),
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                JsonValueKind.Null => string.Empty,
                _ => value.GetRawText(),
            };
        }

        return headers;
    }
}
