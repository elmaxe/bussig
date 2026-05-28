namespace Bussig.Abstractions;

/// <summary>
/// Resolves <see cref="IMessageSerializer"/> instances by content type.
/// </summary>
public interface IMessageSerializerRegistry
{
    /// <summary>
    /// The serializer used when sending messages. Its <see cref="IMessageSerializer.ContentType"/>
    /// is written to the envelope so receivers can pick the matching serializer.
    /// </summary>
    IMessageSerializer DefaultSerializer { get; }

    /// <summary>
    /// Resolves a serializer by its content type. Throws
    /// <see cref="UnknownContentTypeException"/> when no serializer is registered for the type.
    /// </summary>
    IMessageSerializer Resolve(string contentType);
}
