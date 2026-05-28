using System.Globalization;
using Bussig.Abstractions;
using Bussig.Configuration;
using Bussig.Constants;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bussig;

public sealed class PostgresQueueDepthProvider : IQueueDepthProvider
{
    private readonly NpgsqlDataSource _npgsqlDataSource;
    private readonly string _queueDepthSql;

    public PostgresQueueDepthProvider(
        [FromKeyedServices(ServiceKeys.BussigNpgsql)] NpgsqlDataSource npgsqlDataSource,
        IOptions<PostgresSettings> options
    )
    {
        _npgsqlDataSource = npgsqlDataSource;
        var settings = options.Value;
        _queueDepthSql = string.Format(
            CultureInfo.InvariantCulture,
            PsqlStatements.QueueDepth,
            settings.Schema
        );
    }

    public async Task<long> GetDepthAsync(
        string queueName,
        long? cap = null,
        CancellationToken cancellationToken = default
    )
    {
        await using var conn = await _npgsqlDataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(_queueDepthSql, conn);

        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queueName });
        cmd.Parameters.Add(new NpgsqlParameter { Value = cap ?? (object)DBNull.Value });

        var result = await cmd.ExecuteScalarAsync(cancellationToken);

        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }
}
