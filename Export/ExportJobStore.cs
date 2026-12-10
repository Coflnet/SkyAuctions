using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json;
using StackExchange.Redis;
using static Coflnet.Sky.Auctions.Services.ExportService;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>Shared export job state for API requests and workers.</summary>
public interface IExportJobStore
{
    Task<IReadOnlyList<ExportRequest>> GetJobs(string email);
    Task<ExportRequest> GetJob(string email, Guid jobId);
    Task<IReadOnlyList<ExportRequest>> GetActiveJobs();

    /// <summary>Saves a job only if it is new (null status) or matches the expected state.</summary>
    Task<bool> TrySave(ExportRequest job, ExportStatus? expectedStatus, bool? expectedAbort = null);
}

internal sealed class RedisExportJobStore : IExportJobStore
{
    internal const string Prefix = "auctions_export:v1:";
    internal const string ImportMarker = Prefix + "imported_cassandra";
    internal const int JobTtlSeconds = 30 * 24 * 60 * 60;

    // Saving a job and updating both indexes must be atomic, including when two pods race to claim or stop it.
    private const string SaveScript = """
        local current = redis.call('GET', KEYS[1])
        if ARGV[1] == '' then
            if current then return 0 end
        else
            if not current then return 0 end
            local job = cjson.decode(current)
            if job.Status ~= tonumber(ARGV[1]) then return 0 end
            if ARGV[2] ~= '' and job.AbortRequested ~= (ARGV[2] == '1') then return 0 end
        end
        redis.call('SET', KEYS[1], ARGV[3], 'EX', ARGV[4])
        redis.call('SADD', KEYS[2], KEYS[1])
        redis.call('EXPIRE', KEYS[2], ARGV[5])
        if ARGV[6] == '1' then
            redis.call('SADD', KEYS[3], KEYS[1])
        else
            redis.call('SREM', KEYS[3], KEYS[1])
        end
        return 1
        """;
    private const string RemoveExpiredScript = """
        if redis.call('EXISTS', KEYS[2]) == 0 then
            return redis.call('SREM', KEYS[1], KEYS[2])
        end
        return 0
        """;

    // Job and index keys share a Redis Cluster hash slot for atomic updates.
    private const string JobPrefix = Prefix + "{jobs}:";
    private const string ActiveKey = JobPrefix + "active";
    private readonly Func<IDatabase> database;
    private static readonly JsonSerializerSettings JsonSettings = new()
    {
        NullValueHandling = NullValueHandling.Ignore,
        DefaultValueHandling = DefaultValueHandling.Include
    };

    internal RedisExportJobStore(Func<IDatabase> database) => this.database = database;

    internal static string UserKey(string email) => JobPrefix + "user:" + EmailHash(email);
    internal static string JobKey(string email, Guid jobId) => JobPrefix + $"job:{EmailHash(email)}:{jobId:N}";
    internal static string Serialize(ExportRequest job) => JsonConvert.SerializeObject(job.ForStorage(), JsonSettings);
    internal static ExportRequest Deserialize(string raw) => JsonConvert.DeserializeObject<ExportRequest>(raw, JsonSettings);

    private static string EmailHash(string email)
        => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(NormalizeEmail(email))));

    public async Task<ExportRequest> GetJob(string email, Guid jobId)
    {
        var raw = await database().StringGetAsync(JobKey(email, jobId));
        return raw.IsNull ? null : Deserialize(raw);
    }

    public async Task<IReadOnlyList<ExportRequest>> GetJobs(string email)
        => (await ReadIndex(UserKey(email))).OrderByDescending(job => job.RequestedAt).ToList();

    public async Task<IReadOnlyList<ExportRequest>> GetActiveJobs()
        => (await ReadIndex(ActiveKey)).Where(job => IsActive(job.Status)).ToList();

    public Task<bool> TrySave(ExportRequest job, ExportStatus? expectedStatus, bool? expectedAbort = null)
        => TrySave(job, expectedStatus, expectedAbort, JobTtlSeconds);

    internal Task<bool> Import(ExportRequest job, int ttlSeconds) => TrySave(job, null, null, ttlSeconds);
    internal Task<bool> WasImported() => database().KeyExistsAsync(ImportMarker);
    internal Task<bool> MarkImported() => database().StringSetAsync(ImportMarker, "1");

    private async Task<bool> TrySave(ExportRequest job, ExportStatus? expectedStatus, bool? expectedAbort, int ttlSeconds)
    {
        RedisKey[] keys = [JobKey(job.ByEmail, job.JobId), UserKey(job.ByEmail), ActiveKey];
        RedisValue[] args = [
            expectedStatus == null ? "" : (RedisValue)(int)expectedStatus.Value,
            expectedAbort == null ? "" : expectedAbort.Value ? "1" : "0",
            Serialize(job), ttlSeconds, JobTtlSeconds, IsActive(job.Status) ? "1" : "0"
        ];
        return (int)await database().ScriptEvaluateAsync(SaveScript, keys, args) == 1;
    }

    private async Task<List<ExportRequest>> ReadIndex(RedisKey index)
    {
        var db = database();
        var jobs = new List<ExportRequest>();
        foreach (var members in (await db.SetMembersAsync(index)).Chunk(256))
        {
            var keys = Array.ConvertAll(members, member => (RedisKey)(string)member);
            var values = await db.StringGetAsync(keys);
            var cleanup = new List<Task>();
            for (var i = 0; i < values.Length; i++)
            {
                if (values[i].IsNull)
                    cleanup.Add(db.ScriptEvaluateAsync(RemoveExpiredScript, [index, keys[i]]));
                else
                    jobs.Add(Deserialize(values[i]));
            }
            await Task.WhenAll(cleanup);
        }
        return jobs;
    }
}
