using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Cassandra.Data.Linq;
using Cassandra.Mapping;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using RestSharp;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Runs archive exports one at a time: the sold auctions of a tag in a time range are read month by month (archive v2 where it has the
/// month, Scylla otherwise), filtered, and streamed as CSV into the bucket under <see cref="ExportRetention.Prefix"/>.
/// The file can be downloaded through a link signed on every read for <see cref="ExportRetention.Duration"/> after the export finished,
/// and is deleted afterwards. Jobs live in Cassandra (<c>export_jobs_v2</c>); pending and interrupted jobs are picked up again after a restart.
/// </summary>
public class ExportService : BackgroundService
{
    /// <summary>Weight of the exports one user may have pending or running at once.</summary>
    public const int MaxActivePerUser = 4;

    /// <summary>Weight of a full auction export (<see cref="ExportCsvWriter.FullPreset"/>), which is many times larger; any other counts 1.</summary>
    public const int FullWeight = 2;

    internal static int Weight(ExportRequest job) => ExportCsvWriter.IsFull(job.Columns) ? FullWeight : 1;

    /// <summary>Marks a job that was requeued once after a restart; a second interruption fails it instead of looping.</summary>
    internal const string InterruptedMarker = "Interrupted by a restart, started again";

    private const string CsvContentType = "text/csv; charset=utf-8";

    private readonly Table<ExportRequest> exportJobs;
    private readonly QueryService queryService;
    private readonly S3StorageService s3;
    private readonly IExportArchive archive;
    private readonly IExportLive live;
    private readonly ILogger<ExportService> logger;
    private readonly ConcurrentQueue<Guid> pendingJobs = new();
    private readonly ConcurrentDictionary<Guid, ExportRequest> knownJobs = new();
    private readonly ConcurrentDictionary<Guid, CancellationTokenSource> running = new();
    private readonly int partSize;
    private readonly TimeSpan recoveryDelay;

    public ExportService(
        ISession session,
        QueryService queryService,
        ILogger<ExportService> logger,
        IConfiguration config,
        S3StorageService s3 = null,
        ArchivedAuctionReader archiveReader = null)
    {
        var mapping = new MappingConfiguration().Define(
            new Map<ExportRequest>()
                .TableName("export_jobs_v2")
                .PartitionKey(e => e.ByEmail)
                .ClusteringKey(
                    new Tuple<string, SortOrder>("requestedat", SortOrder.Descending),
                    new Tuple<string, SortOrder>("jobid", SortOrder.Ascending))
                .Column(e => e.Flags, cm => cm.WithDbType<int>())
                .Column(e => e.Status, cm => cm.WithDbType<int>())
        );

        exportJobs = new Table<ExportRequest>(session, mapping);
        exportJobs.CreateIfNotExists();
        this.queryService = queryService;
        this.s3 = s3;
        this.logger = logger;

        archive = archiveReader != null && archiveReader.IsEnabled ? new ReaderExportArchive(archiveReader) : null;
        if (archive == null)
            logger.LogWarning("Archive v2 reader is not available: exports read every month from Scylla");
        live = new ScyllaExportLive(queryService);

        var configuredPart = config.GetValue<int?>("S3:ExportPartSizeBytes") ?? 16 * 1024 * 1024;
        partSize = Math.Max(MultipartUploadStream.MinPartSize, configuredPart);
        // a rolling update overlaps old and new pod: wait until the old one stopped before taking over its jobs
        recoveryDelay = TimeSpan.FromSeconds(config.GetValue<int?>("EXPORT:RecoveryDelaySeconds") ?? 120);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Export service started");
        _ = Task.Run(() => RecoverAfterDelay(stoppingToken), stoppingToken);
        _ = Task.Run(() => DeleteExpiredLoop(stoppingToken), stoppingToken);
        while (!stoppingToken.IsCancellationRequested)
        {
            if (!pendingJobs.TryDequeue(out var jobId))
            {
                await Task.Delay(2000, stoppingToken);
                continue;
            }

            if (!knownJobs.TryGetValue(jobId, out var request))
                continue;

            if (request.AbortRequested || request.Status != ExportStatus.Pending)
                continue;

            await Run(request, stoppingToken);
        }
    }

    private async Task Run(ExportRequest request, CancellationToken stoppingToken)
    {
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        running[request.JobId] = cancel;
        try
        {
            request.Status = ExportStatus.InProgress;
            await Save(request);
            await RunExport(request, cancel.Token);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // shutting down: the job stays InProgress and the next instance runs it again (RecoverAfterDelay)
            logger.LogInformation("Export job {JobId} interrupted by shutdown", request.JobId);
        }
        catch (Exception) when (request.AbortRequested)
        {
            // cancelled through AbortScheduled; some clients surface the cancellation as their own exception type
            request.Status = ExportStatus.Aborted;
            request.CompletedAt = DateTime.UtcNow;
            await Save(request);
        }
        catch (Exception e)
        {
            logger.LogError(e, "Failed export job {JobId}", request.JobId);
            request.Status = ExportStatus.Failed;
            request.Error = UserFacingError(e).Truncate(1024);
            request.CompletedAt = DateTime.UtcNow;
            await Save(request);
            try
            {
                await SendExportFailureToDiscord(request);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to send export failure webhook");
            }
        }
        finally
        {
            running.TryRemove(request.JobId, out _);
        }
    }

    private async Task RunExport(ExportRequest request, CancellationToken ct)
    {
        if (s3 == null)
            throw new CoflnetException("export_storage_disabled", "Export storage is not enabled");

        logger.LogInformation("Exporting job {JobId}: {Tag} {Start}..{End}", request.JobId, request.ItemTag, request.Start, request.End);

        if (request.End <= request.Start)
            throw new CoflnetException("invalid_time_range", "End has to be after start");
        if (request.End > DateTime.UtcNow.AddMinutes(5))
            throw new CoflnetException("end_in_future", "End time may not be in the future");

        var writer = new ExportCsvWriter(request.Columns)
        {
            Filter = queryService.CompileFilter(ItemFilters(request.Filters)),
            Users = (request.Users ?? new List<string>())
                .Where(u => !string.IsNullOrWhiteSpace(u))
                .Select(ExportCsvWriter.Normalize)
                .ToHashSet(),
            UniqueItems = request.Flags.HasFlag(ExportFlags.UniqueItems),
        };

        var key = ExportRetention.Key(request.JobId, DateTime.UtcNow);
        var fileName = ExportRetention.FileName(request.ItemTag, request.Start, request.End);
        var months = new MonthTally();
        var source = new ExportRowSource(archive, live)
        {
            OnMonth = (_, fromArchive) =>
            {
                if (fromArchive)
                    months.FromArchive++;
                else
                    months.FromLive++;
            },
        };
        int rowCount;
        long bytes;
        await using (var upload = new MultipartUploadStream(s3, key, CsvContentType, ExportRetention.ContentDisposition(fileName), partSize, ct))
        {
            await using (var text = new StreamWriter(upload, new UTF8Encoding(false), 64 * 1024, leaveOpen: true))
            {
                rowCount = await writer.WriteAsync(source.ReadSoldAsync(request.ItemTag, request.Start, request.End, ct), text, ct);
            }
            await upload.CompleteAsync();
            bytes = upload.BytesWritten;
        }

        request.S3Key = key;
        request.SignedUrl = null;
        request.SignedUrlExpiresAt = null;
        request.Status = ExportStatus.Done;
        request.RowCount = rowCount;
        request.Error = null;
        request.CompletedAt = DateTime.UtcNow;
        await Save(request);

        logger.LogInformation("Completed export job {JobId}: {Rows} rows, {Bytes} bytes, {ArchiveMonths} months from the archive, {LiveMonths} from Scylla",
            request.JobId, rowCount, bytes, months.FromArchive, months.FromLive);

        try
        {
            await SendExportSuccessToDiscord(WithDownloadLink(request, DateTime.UtcNow, Sign));
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to send export success webhook");
        }
    }

    public async Task<ExportRequest> RequestExport(ExportRequest request)
    {
        request.ByEmail = NormalizeEmail(request.ByEmail);
        if (string.IsNullOrWhiteSpace(request.ByEmail))
            throw new CoflnetException("missing_email", "ByEmail is required");

        request.ItemTag = request.ItemTag?.Trim();
        if (string.IsNullOrWhiteSpace(request.ItemTag))
            throw new CoflnetException("missing_item", "ItemTag is required");

        request.DiscordWebhookUrl = string.IsNullOrWhiteSpace(request.DiscordWebhookUrl) ? null : request.DiscordWebhookUrl.Trim();
        if (request.DiscordWebhookUrl != null && !IsDiscordWebhook(request.DiscordWebhookUrl))
            throw new CoflnetException("invalid_webhook", "The Discord webhook url has to look like https://discord.com/api/webhooks/...");

        // columns are checked now, not when the job runs
        _ = new ExportCsvWriter(request.Columns);

        request.JobId = Guid.NewGuid();
        request.RequestedAt = DateTime.UtcNow;

        if (request.Start == default && request.Filters?.TryGetValue("EndAfter", out var startUnix) == true)
            request.Start = FromUnix(startUnix, "EndAfter");
        if (request.End == default && request.Filters?.TryGetValue("EndBefore", out var endUnix) == true)
            request.End = FromUnix(endUnix, "EndBefore");

        if (request.Start == default || request.End == default)
            throw new CoflnetException("missing_time_range", "Start and End are required");
        if (request.End <= request.Start)
            throw new CoflnetException("invalid_time_range", "End has to be after start");

        var active = (await GetScheduled(request.ByEmail)).Sum(Weight);
        if (active + Weight(request) > MaxActivePerUser)
            throw new CoflnetException("too_many_exports",
                $"You can have {MaxActivePerUser} exports waiting or running at once (a full auction export counts as {FullWeight}), please wait until one finished");

        request.Status = ExportStatus.Pending;
        request.AbortRequested = false;
        request.S3Key = null;
        request.SignedUrl = null;
        request.SignedUrlExpiresAt = null;
        request.RowCount = 0;
        request.CompletedAt = null;
        request.Error = null;

        await Save(request);
        knownJobs[request.JobId] = request;
        pendingJobs.Enqueue(request.JobId);

        try
        {
            await SendExportQueuedToDiscord(request);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to send export queued webhook");
        }

        return request;
    }

    /// <summary>Every job of the user, newest first; finished ones carry a freshly signed download link until they expire.</summary>
    public async Task<IEnumerable<ExportRequest>> GetJobs(string email)
    {
        var normalized = NormalizeEmail(email);
        var jobs = await exportJobs.Where(r => r.ByEmail == normalized).ExecuteAsync();
        var now = DateTime.UtcNow;
        return jobs.OrderByDescending(j => j.RequestedAt).Select(j => WithDownloadLink(j, now, Sign)).ToList();
    }

    public async Task<IEnumerable<ExportRequest>> GetScheduled(string email)
    {
        var jobs = await GetJobs(email);
        return jobs.Where(j => j.Status == ExportStatus.Pending || j.Status == ExportStatus.InProgress);
    }

    public async Task<IEnumerable<ExportRequest>> GetExports(string email)
    {
        var jobs = await GetJobs(email);
        return jobs.Where(j =>
            j.Status == ExportStatus.Done ||
            j.Status == ExportStatus.Failed ||
            j.Status == ExportStatus.Deleted);
    }

    public async Task AbortScheduled(string email, Guid jobId)
    {
        var job = await GetJob(email, jobId);
        if (job == null)
            throw new CoflnetException("not_found", "Export job not found");

        if (job.Status != ExportStatus.Pending && job.Status != ExportStatus.InProgress)
            throw new CoflnetException("not_abortable", "Only waiting or running exports can be aborted");

        job.AbortRequested = true;
        if (knownJobs.TryGetValue(jobId, out var local))
            local.AbortRequested = true;
        if (running.TryGetValue(jobId, out var cancel))
        {
            // Run() saves Aborted once the export stopped
            cancel.Cancel();
            return;
        }

        job.Status = ExportStatus.Aborted;
        job.CompletedAt = DateTime.UtcNow;
        if (local != null)
        {
            local.Status = job.Status;
            local.CompletedAt = job.CompletedAt;
        }
        await Save(job);
    }

    public async Task DeleteExport(string email, Guid jobId)
    {
        if (s3 == null)
            throw new CoflnetException("export_storage_disabled", "Export storage is not enabled");

        var job = await GetJob(email, jobId);
        if (job == null)
            throw new CoflnetException("not_found", "Export job not found");

        if (job.Status == ExportStatus.InProgress || job.Status == ExportStatus.Pending)
            throw new CoflnetException("job_active", "Abort scheduled export before deleting");

        if (!string.IsNullOrWhiteSpace(job.S3Key))
            await s3.DeleteBlob(job.S3Key);

        job.SignedUrl = null;
        job.SignedUrlExpiresAt = null;
        job.Status = ExportStatus.Deleted;
        job.CompletedAt ??= DateTime.UtcNow;

        await Save(job);
        knownJobs[job.JobId] = job;
    }

    /// <summary>
    /// <paramref name="job"/> with <see cref="ExportRequest.SignedUrl"/> signed for the time left and <see cref="ExportRequest.SignedUrlExpiresAt"/>
    /// set to when the file expires; both null unless the job is done and has a file. The stored S3 key is not returned.
    /// </summary>
    internal static ExportRequest WithDownloadLink(ExportRequest job, DateTime now, Func<string, TimeSpan, string> sign)
    {
        job.SignedUrl = null;
        job.SignedUrlExpiresAt = null;
        if (job.Status == ExportStatus.Done && job.CompletedAt != null && !string.IsNullOrEmpty(job.S3Key))
        {
            job.SignedUrlExpiresAt = ExportRetention.ExpiresAt(job.CompletedAt.Value);
            var left = ExportRetention.RemainingAt(job.CompletedAt.Value, now);
            if (left != null && sign != null)
                job.SignedUrl = sign(job.S3Key, left.Value);
        }
        return job;
    }

    /// <summary>The filters of a job without the time range, which the export reads as <see cref="ExportRequest.Start"/>/<see cref="ExportRequest.End"/>.</summary>
    internal static Dictionary<string, string> ItemFilters(Dictionary<string, string> filters)
        => (filters ?? new Dictionary<string, string>())
            .Where(kv => !kv.Key.Trim().Equals("EndAfter", StringComparison.OrdinalIgnoreCase)
                      && !kv.Key.Trim().Equals("EndBefore", StringComparison.OrdinalIgnoreCase))
            .ToDictionary(kv => kv.Key, kv => kv.Value);

    /// <summary>Only Discord webhooks are called: anything else would let a user make this service request any url.</summary>
    internal static bool IsDiscordWebhook(string url)
    {
        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri) || uri.Scheme != Uri.UriSchemeHttps || !uri.IsDefaultPort || !string.IsNullOrEmpty(uri.UserInfo))
            return false;
        var host = uri.Host.ToLowerInvariant();
        if (host != "discord.com" && host != "discordapp.com" && host != "ptb.discord.com" && host != "canary.discord.com")
            return false;
        // /api/webhooks/{id}/{token} or the versioned /api/v10/webhooks/...
        return System.Text.RegularExpressions.Regex.IsMatch(uri.AbsolutePath, @"^/api/(v\d+/)?webhooks/[^/]+/[^/]+");
    }

    /// <summary>The message stored for a failed job: the message of our own errors, a generic text for anything unexpected.</summary>
    internal static string UserFacingError(Exception e) => e is CoflnetException
        ? e.Message
        : "The export failed unexpectedly, please try again later or contact support with the export id";

    private static DateTime FromUnix(string value, string name)
    {
        if (!long.TryParse(value, out var seconds))
            throw new CoflnetException("invalid_params", $"{name} has to be a unix timestamp in seconds");
        try
        {
            return DateTimeOffset.FromUnixTimeSeconds(seconds).UtcDateTime;
        }
        catch (ArgumentOutOfRangeException)
        {
            throw new CoflnetException("invalid_params", $"{name} is out of range");
        }
    }

    private string Sign(string key, TimeSpan duration) => s3?.GetSignedDownloadUrl(key, duration);

    /// <summary>
    /// Queues the jobs that were pending when the service stopped, and runs interrupted ones (InProgress) once more;
    /// a job interrupted a second time fails, so an export that kills the service can not loop.
    /// </summary>
    private async Task RecoverAfterDelay(CancellationToken stoppingToken)
    {
        try
        {
            await Task.Delay(recoveryDelay, stoppingToken);
            var jobs = (await exportJobs.ExecuteAsync())
                .Where(j => j.Status == ExportStatus.Pending || j.Status == ExportStatus.InProgress)
                .OrderBy(j => j.RequestedAt)
                .ToList();
            foreach (var job in jobs)
            {
                if (knownJobs.ContainsKey(job.JobId))
                    continue;
                if (job.Status == ExportStatus.InProgress)
                {
                    if (job.Error == InterruptedMarker)
                    {
                        job.Status = ExportStatus.Failed;
                        job.Error = "The export was interrupted twice, please start it again with a shorter time range";
                        job.CompletedAt = DateTime.UtcNow;
                        await Save(job);
                        continue;
                    }
                    job.Status = ExportStatus.Pending;
                    job.Error = InterruptedMarker;
                    await Save(job);
                }
                knownJobs[job.JobId] = job;
                pendingJobs.Enqueue(job.JobId);
            }
            logger.LogInformation("Recovered {Count} export jobs", jobs.Count);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            logger.LogError(e, "Could not recover export jobs");
        }
    }

    /// <summary>Hourly: deletes export files past <see cref="ExportRetention.DeleteAfter"/>.</summary>
    private async Task DeleteExpiredLoop(CancellationToken stoppingToken)
    {
        if (s3 == null)
            return;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var now = DateTime.UtcNow;
                var keys = await s3.ListBlobs(ExportRetention.Prefix, stoppingToken);
                var deleted = 0;
                foreach (var key in keys.Where(k => ExportRetention.IsDeletable(k, now)))
                {
                    await s3.DeleteBlob(key, stoppingToken);
                    deleted++;
                }
                if (deleted > 0)
                    logger.LogInformation("Deleted {Count} expired export files", deleted);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                logger.LogError(e, "Could not delete expired export files");
            }
            await Task.Delay(TimeSpan.FromHours(1), stoppingToken).ContinueWith(_ => { });
        }
    }

    private async Task<ExportRequest> GetJob(string email, Guid jobId)
    {
        var jobs = await exportJobs.Where(r => r.ByEmail == NormalizeEmail(email)).ExecuteAsync();
        return jobs.FirstOrDefault(j => j.JobId == jobId);
    }

    /// <summary>Stores the job; download links are signed on read and never stored.</summary>
    private Task Save(ExportRequest request) => exportJobs.Insert(request.ForStorage()).ExecuteAsync();

    private static string NormalizeEmail(string email) => (email ?? string.Empty).Trim().ToLowerInvariant();

    private async Task SendDiscordWebhook(string webhookUrl, string content, string context)
    {
        if (string.IsNullOrWhiteSpace(webhookUrl) || !IsDiscordWebhook(webhookUrl))
            return;
        var client = new RestClient(new RestClientOptions { FollowRedirects = false, Timeout = TimeSpan.FromSeconds(20) });
        var webhookRequest = new RestRequest(webhookUrl, Method.Post);
        var payloadJson = JsonConvert.SerializeObject(new { content });
        webhookRequest.AddParameter("payload_json", payloadJson, ParameterType.RequestBody);
        var response = await client.ExecuteAsync(webhookRequest);
        if (!response.IsSuccessful)
        {
            logger.LogError("Failed to send {Context} webhook: {Status} {Error}", context, response.StatusCode, response.ErrorMessage);
        }
    }

    private Task SendExportQueuedToDiscord(ExportRequest request)
    {
        var content = $"Export of {request.ItemTag} queued (job {request.JobId}). Follow it on https://sky.coflnet.com/exports";
        return SendDiscordWebhook(request.DiscordWebhookUrl, content, "queued");
    }

    private Task SendExportSuccessToDiscord(ExportRequest request)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"Export of {request.ItemTag} finished: {request.RowCount} rows");
        if (!string.IsNullOrEmpty(request.SignedUrl))
            sb.AppendLine($"Download (until <t:{new DateTimeOffset(request.SignedUrlExpiresAt.Value).ToUnixTimeSeconds()}:f>): {request.SignedUrl}");
        sb.AppendLine("All your exports: https://sky.coflnet.com/exports");
        return SendDiscordWebhook(request.DiscordWebhookUrl, sb.ToString(), "success");
    }

    private Task SendExportFailureToDiscord(ExportRequest request)
    {
        var content = $"Export of {request.ItemTag} failed (job {request.JobId}): {request.Error}";
        return SendDiscordWebhook(request.DiscordWebhookUrl, content, "failure");
    }

    /// <summary>Counts the months an export read from each store, for the completion log line.</summary>
    private sealed class MonthTally
    {
        public int FromArchive;
        public int FromLive;
    }

    public class ExportRequest
    {
        public Guid JobId { get; set; }
        public string ByEmail { get; set; }
        public DateTime RequestedAt { get; set; }
        public string ItemTag { get; set; }
        public DateTime Start { get; set; }
        public DateTime End { get; set; }
        public Dictionary<string, string> Filters { get; set; }
        public List<string> Users { get; set; }
        public ExportFlags Flags { get; set; }
        public List<string> Columns { get; set; }
        public string S3Key { get; set; }
        public string SignedUrl { get; set; }
        public DateTime? SignedUrlExpiresAt { get; set; }
        public int RowCount { get; set; }
        public ExportStatus Status { get; set; }
        public bool AbortRequested { get; set; }
        public DateTime? CompletedAt { get; set; }
        public string Error { get; set; }
        public string DiscordWebhookUrl { get; set; }

        /// <summary>A copy without the signed link, which is only ever computed on read.</summary>
        internal ExportRequest ForStorage()
        {
            var copy = (ExportRequest)MemberwiseClone();
            copy.SignedUrl = null;
            copy.SignedUrlExpiresAt = null;
            return copy;
        }
    }

    public enum ExportStatus
    {
        Pending,
        InProgress,
        Done,
        Failed,
        Aborted,
        Deleted
    }

    [Flags]
    public enum ExportFlags
    {
        None,
        IncludeSocial = 1,
        InventoryCheck = 2,
        UniqueItems = 4
    }
}
