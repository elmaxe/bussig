namespace Bussig.Abstractions;

/// <summary>
/// Cleartext metadata describing how a message body was encrypted.
/// Carried in the envelope so receivers can decrypt without out-of-band coordination.
/// </summary>
public sealed record EncryptionMetadata
{
    /// <summary>
    /// Algorithm identifier (e.g. "AES-256-GCM").
    /// </summary>
    public required string Algorithm { get; init; }

    /// <summary>
    /// Key identifier the receiver should use to look up the decryption key.
    /// </summary>
    public required string KeyId { get; init; }

    /// <summary>
    /// Base64-encoded initialization vector / nonce.
    /// </summary>
    public required string Iv { get; init; }

    /// <summary>
    /// Base64-encoded authentication tag for AEAD modes (null when not applicable).
    /// </summary>
    public string? AuthTag { get; init; }
}
