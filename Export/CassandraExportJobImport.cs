using System;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Cassandra.Data.Linq;
using Cassandra.Mapping;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using static Coflnet.Sky.Auctions.Services.ExportService;

namespace Coflnet.Sky.Auctions.Services;

internal sealed class CassandraExportJobImport(IServiceProvider services, RedisExportJobStore store, IConfiguration config,
    ILogger<CassandraExportJobImport> logger)
{
    private const string TableName = "export_jobs_v2";

    internal async Task ImportAsync(CancellationToken ct)
    {
        try
        {
            if (!config.GetValue("EXPORT:IMPORT_CASSANDRA_JOBS", true) || await store.WasImported())
                return;

            var session = services.GetRequiredService<ISession>();
            var table = await session.ExecuteAsync(new SimpleStatement(
                "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", session.Keyspace, TableName));
            if (table.IsExhausted())
                return;

            var mapping = new MappingConfiguration().Define(new Map<ExportRequest>()
                .TableName(TableName)
                .PartitionKey(e => e.ByEmail)
                .ClusteringKey(
                    new Tuple<string, SortOrder>("requestedat", SortOrder.Descending),
                    new Tuple<string, SortOrder>("jobid", SortOrder.Ascending))
                .Column(e => e.Flags, cm => cm.WithDbType<int>())
                .Column(e => e.Status, cm => cm.WithDbType<int>()));

            var count = 0;
            foreach (var job in await new Table<ExportRequest>(session, mapping).ExecuteAsync())
            {
                ct.ThrowIfCancellationRequested();
                var ageSeconds = (int)Math.Clamp((DateTime.UtcNow - job.RequestedAt).TotalSeconds, 0, RedisExportJobStore.JobTtlSeconds);
                var ttl = RedisExportJobStore.JobTtlSeconds - ageSeconds;
                if (ttl > 0 && await store.Import(job, ttl))
                    count++;
            }
            await store.MarkImported();
            logger.LogInformation("Imported {Count} Cassandra export jobs into Redis", count);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            logger.LogError(e, "Could not import Cassandra export jobs into Redis");
        }
    }
}
