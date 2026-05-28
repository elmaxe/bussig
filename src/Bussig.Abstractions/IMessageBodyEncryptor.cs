namespace Bussig.Abstractions;

/// <summary>
/// Transforms message body bytes during send (encryption) and receive (decryption).
/// Implementations are responsible for choosing algorithms, generating IVs, and managing keys.
/// Implementations must be thread-safe; a single instance is resolved for all messages.
/// </summary>
public interface IMessageBodyEncryptor
{
    /// <summary>
    /// Encrypts the serialized body and returns the ciphertext along with the metadata that the
    /// receiver needs to decrypt it.
    /// </summary>
    Task<MessageEncryptionResult> EncryptAsync(
        byte[] plaintext,
        CancellationToken cancellationToken
    );

    /// <summary>
    /// Decrypts the previously-encrypted body using the metadata carried in the envelope.
    /// </summary>
    Task<byte[]> DecryptAsync(
        byte[] ciphertext,
        EncryptionMetadata metadata,
        CancellationToken cancellationToken
    );
}

/// <summary>
/// Output of <see cref="IMessageBodyEncryptor.EncryptAsync"/>.
/// </summary>
public sealed record MessageEncryptionResult
{
    public required byte[] Ciphertext { get; init; }
    public required EncryptionMetadata Metadata { get; init; }
}
