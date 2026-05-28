using Bussig.Abstractions;

namespace Bussig.Serialization;

internal sealed class MessageSerializerRegistry : IMessageSerializerRegistry
{
    private readonly Dictionary<string, IMessageSerializer> _byContentType;

    public MessageSerializerRegistry(
        IEnumerable<IMessageSerializer> serializers,
        IMessageSerializer defaultSerializer
    )
    {
        _byContentType = serializers.ToDictionary(
            s => s.ContentType,
            StringComparer.OrdinalIgnoreCase
        );
        if (!_byContentType.ContainsKey(defaultSerializer.ContentType))
        {
            _byContentType[defaultSerializer.ContentType] = defaultSerializer;
        }
        DefaultSerializer = defaultSerializer;
    }

    public IMessageSerializer DefaultSerializer { get; }

    public IMessageSerializer Resolve(string contentType)
    {
        if (_byContentType.TryGetValue(contentType, out var serializer))
        {
            return serializer;
        }

        throw new UnknownContentTypeException(contentType);
    }
}
