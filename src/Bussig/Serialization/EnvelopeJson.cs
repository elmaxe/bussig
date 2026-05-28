using System.Text.Json;
using System.Text.Json.Serialization;

namespace Bussig.Serialization;

/// <summary>
/// Shared JSON options for serializing the <see cref="Bussig.Abstractions.MessageEnvelope"/>.
/// Envelope serialization is always System.Text.Json, regardless of the body serializer.
/// </summary>
internal static class EnvelopeJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };
}
