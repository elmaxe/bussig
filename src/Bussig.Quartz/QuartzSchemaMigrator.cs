using System.Globalization;
using System.Text;
using Bussig.Configuration;
using Bussig.Constants;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bussig.Quartz;

/// <summary>
/// Ensures the Quartz AdoJobStore tables exist before the scheduler starts. Registered as a
/// hosted service ahead of the Quartz hosted service so the schema is in place on first boot.
/// Idempotent: the embedded script uses CREATE TABLE IF NOT EXISTS.
/// </summary>
internal sealed class QuartzSchemaMigrator(
    [FromKeyedServices(ServiceKeys.BussigNpgsql)] NpgsqlDataSource dataSource,
    IOptions<PostgresSettings> settings,
    ILogger<QuartzSchemaMigrator> logger
) : IHostedService
{
    private static readonly CompositeFormat SchemaSql = CompositeFormat.Parse(LoadSqlResource());

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var schema = settings.Value.Schema;

        logger.LogInformation("Ensuring Quartz schema in {Schema}", schema);

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        var sql = string.Format(CultureInfo.InvariantCulture, SchemaSql, schema);
        await using (var command = new NpgsqlCommand(sql, connection, transaction))
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);

        logger.LogDebug("Quartz schema in {Schema} upserted", schema);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private static string LoadSqlResource()
    {
        var assemblyLocation = Path.GetDirectoryName(typeof(QuartzSchemaMigrator).Assembly.Location)!;
        var filePath = Path.Join(assemblyLocation, "quartz_schema.sql");
        return File.ReadAllText(filePath);
    }
}
