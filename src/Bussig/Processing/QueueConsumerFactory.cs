using Bussig.Abstractions;
using Bussig.Processing.Internal;
using Bussig.Processing.Internal.Strategies;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bussig.Processing;

/// <summary>
/// Factory for creating QueueConsumer instances with the appropriate processing strategy.
/// </summary>
public sealed class QueueConsumerFactory
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly PostgresMessageReceiver _receiver;
    private readonly IDistributedLockManager _lockManager;
    private readonly ILoggerFactory _loggerFactory;
    private readonly IReadOnlyList<Type> _globalMiddleware;
    private readonly bool _attachmentsEnabled;
    private readonly bool _encryptionEnabled;

    public QueueConsumerFactory(
        IServiceScopeFactory scopeFactory,
        PostgresMessageReceiver receiver,
        IDistributedLockManager lockManager,
        ILoggerFactory loggerFactory,
        IReadOnlyList<Type> globalMiddleware,
        bool attachmentsEnabled,
        bool encryptionEnabled
    )
    {
        _scopeFactory = scopeFactory;
        _receiver = receiver;
        _lockManager = lockManager;
        _loggerFactory = loggerFactory;
        _globalMiddleware = globalMiddleware;
        _attachmentsEnabled = attachmentsEnabled;
        _encryptionEnabled = encryptionEnabled;
    }

    public QueueConsumer Create(ProcessorRegistration registration)
    {
        var logger = _loggerFactory.CreateLogger<QueueConsumer>();

        var config = new ProcessorConfiguration
        {
            QueueName = registration.QueueName,
            MessageType = registration.MessageType,
            ProcessorType = registration.ProcessorType,
            ResponseMessageType = registration.ResponseMessageType,
            BatchMessageType = registration.BatchMessageType,
            Options = registration.Options,
            GlobalMiddleware = _globalMiddleware,
            AttachmentsEnabled = _attachmentsEnabled,
            EncryptionEnabled = _encryptionEnabled,
        };

        var concurrencySemaphore = new SemaphoreSlim(
            registration.Options.Polling.MaxConcurrency,
            registration.Options.Polling.MaxConcurrency
        );

        IMessageProcessingStrategy strategy;
        if (registration.IsBatchProcessor)
        {
            strategy = new BatchMessageStrategy(
                config,
                _scopeFactory,
                _receiver,
                logger,
                concurrencySemaphore
            );
        }
        else
        {
            strategy = new SingleMessageStrategy(
                config,
                _scopeFactory,
                _receiver,
                logger,
                concurrencySemaphore
            );
        }

        if (registration.Options.Polling.SingletonProcessing.EnableSingletonProcessing)
        {
            var singletonOptions = registration.Options.Polling.SingletonProcessing;
            strategy = new SingletonProcessingStrategy(
                strategy,
                _lockManager,
                registration.QueueName,
                _loggerFactory.CreateLogger<SingletonProcessingStrategy>(),
                singletonOptions
            );
        }

        return new QueueConsumer(strategy, registration.QueueName, logger, concurrencySemaphore);
    }
}
