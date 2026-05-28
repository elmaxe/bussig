namespace Bussig.Abstractions;

/// <summary>
/// Reports the number of messages currently available for processing on a queue.
/// Used for observability and for autoscaling (e.g. KEDA).
/// </summary>
public interface IQueueDepthProvider
{
    /// <summary>
    /// Returns the number of available messages on the queue: visible, not in-flight (unlocked),
    /// and within their delivery-attempt limit. Excludes delayed, retry-exhausted, and dead-lettered messages.
    /// </summary>
    /// <param name="queueName">The queue name (the message URN).</param>
    /// <param name="cap">
    /// Optional upper bound on the scan: once <paramref name="cap"/> available messages are counted, scanning stops
    /// and <paramref name="cap"/> is returned. Pass <see langword="null"/> for an exact count.
    /// </param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task<long> GetDepthAsync(
        string queueName,
        long? cap = null,
        CancellationToken cancellationToken = default
    );
}
