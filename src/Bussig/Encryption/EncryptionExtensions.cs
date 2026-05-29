using Bussig.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace Bussig.Encryption;

public static class EncryptionExtensions
{
    /// <summary>
    /// Enables body encryption/decryption using the provided <see cref="IMessageBodyEncryptor"/>
    /// implementation. Registers the encryptor as a singleton and slots
    /// <see cref="Sending.OutgoingEncryptionMiddleware"/> and
    /// <see cref="Processing.Middleware.IncomingDecryptionMiddleware"/> into the default
    /// pipeline.
    /// </summary>
    public static void UseEncryption<TEncryptor>(
        this IBussigRegistrationConfigurator configurator,
        IServiceCollection services
    )
        where TEncryptor : class, IMessageBodyEncryptor
    {
        services.AddSingleton<IMessageBodyEncryptor, TEncryptor>();
        if (configurator is BussigRegistrationConfigurator impl)
        {
            impl.EncryptionEnabled = true;
        }
    }
}
