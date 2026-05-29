namespace Bussig.Abstractions;

/// <summary>
/// Thrown when a message is received whose envelope content type has no matching
/// <see cref="IMessageSerializer"/> registered.
/// </summary>
public sealed class UnknownContentTypeException : Exception
{
    public string ContentType { get; }

    public UnknownContentTypeException(string contentType)
        : base($"No IMessageSerializer is registered for content type '{contentType}'.")
    {
        ContentType = contentType;
    }
}
