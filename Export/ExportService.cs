using Coflnet.Sky.Auctions.Archive;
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
    private readonly ExportQueue pendingJobs = new();
    private readonly ConcurrentDictionary<Guid, ExportRequest> knownJobs = new();
    private readonly ConcurrentDictionary<Guid, CancellationTokenSource> running = new();
    private readonly int partSize;
    private readonly TimeSpan recoveryDelay;

    /// <summary>Job rows expire after this, long after their file was deleted.</summary>
    private static readonly int JobTtlSeconds = (int)TimeSpan.FromDays(30).TotalSeconds;

    /// <summary>How often stored jobs are checked for pending ones this instance does not know (e.g. queued on the previous pod).</summary>
    private static readonly TimeSpan RescanInterval = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan StopPollInterval = TimeSpan.FromSeconds(30);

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

        archive = archiveReader != null && archiveReader.IsEnabled ? new ReaderExportArchive(archiveReader, ScyllaArchiveOptions.From(config)) : null;
        if (archive == null)
            logger.LogWarning("Archive v2 reader is not available: exports read every month from Scylla");
        live = new ScyllaExportLive(queryService);

        var configuredPart = config.GetValue<int?>("S3:ExportPartSizeBytes") ?? 16 * 1024 * 1024;
        partSize = Math.Max(MultipartUploadStream.MinPartSize, configuredPart);
        // a rolling update overlaps old and new pod: wait until the old one stopped before taking over its running job
        recoveryDelay = TimeSpan.FromSeconds(config.GetValue<int?>("EXPORT:RecoveryDelaySeconds") ?? 300);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Export service started");
        _ = Task.Run(() => RecoverLoop(stoppingToken), stoppingToken);
        _ = Task.Run(() => DeleteExpiredLoop(stoppingToken), stoppingToken);
        while (!stoppingToken.IsCancellationRequested)
        {
            if (!pendingJobs.TryTake(out var jobId))
            {
                await Task.Delay(2000, stoppingToken).ContinueWith(_ => { });
                continue;
            }

            if (!knownJobs.TryGetValue(jobId, out var request))
                continue;

            try
            {
                // another pod may have started (or a user stopped) this job since it was queued here: run what is stored
                var stored = await GetJob(request.ByEmail, jobId);
                if (stored == null || stored.Status != ExportStatus.Pending)
                {
                    knownJobs.TryRemove(jobId, out _);
                    continue;
                }
                stored.AbortRequested |= request.AbortRequested;
                knownJobs[jobId] = stored;
                await Run(stored, stoppingToken);
            }
            catch (Exception e)
            {
                // never let a failing save stop the host (BackgroundService exceptions stop it by default)
                logger.LogError(e, "Export job {JobId} could not be finished", jobId);
            }
        }
    }

    private async Task Run(ExportRequest request, CancellationToken stoppingToken)
    {
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        // registered before the abort check: AbortScheduled sets the flag before it looks for the token, so an abort is never lost
        running[request.JobId] = cancel;
        try
        {
            if (request.AbortRequested || request.Status != ExportStatus.Pending)
            {
                if (request.AbortRequested && request.Status == ExportStatus.Pending)
                    await Finish(request, ExportStatus.Aborted, null);
                return;
            }
            request.Status = ExportStatus.InProgress;
            await Save(request);
            using var stopWatching = new CancellationTokenSource();
            _ = WatchForStop(request, cancel, stopWatching.Token);
            try
            {
                await RunExport(request, cancel.Token);
            }
            finally
            {
                stopWatching.Cancel();
            }
        }
        catch (Exception) when (stoppingToken.IsCancellationRequested && !request.AbortRequested)
        {
            // shutting down (whatever exception type the cancellation surfaced as): the job stays InProgress and is run again after the restart
            logger.LogInformation("Export job {JobId} interrupted by shutdown", request.JobId);
        }
        catch (Exception) when (request.AbortRequested)
        {
            // cancelled through AbortScheduled; some clients surface the cancellation as their own exception type
            await Finish(request, ExportStatus.Aborted, null);
        }
        catch (Exception e)
        {
            logger.LogError(e, "Failed export job {JobId}", request.JobId);
            await Finish(request, ExportStatus.Failed, UserFacingError(e).Truncate(1024));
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
            if (request.Status != ExportStatus.Pending && request.Status != ExportStatus.InProgress)
                knownJobs.TryRemove(request.JobId, out _);
        }
    }

    private Task Finish(ExportRequest request, ExportStatus status, string error)
    {
        request.Status = status;
        request.Error = error;
        request.CompletedAt = DateTime.UtcNow;
        return Save(request);
    }

    /// <summary>A stop sent to another pod is only stored: the pod running the job looks for it every <see cref="StopPollInterval"/>.</summary>
    private async Task WatchForStop(ExportRequest request, CancellationTokenSource cancel, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(StopPollInterval, ct).ContinueWith(_ => { });
            if (ct.IsCancellationRequested)
                return;
            try
            {
                if (await StopStored(request))
                {
                    cancel.Cancel();
                    return;
                }
            }
            catch (Exception e)
            {
                logger.LogWarning(e, "Could not check export job {JobId} for a stop", request.JobId);
            }
        }
    }

    /// <summary>Whether a stop for the job was stored (by any pod); sets the flag on <paramref name="request"/>.</summary>
    private async Task<bool> StopStored(ExportRequest request)
    {
        var stored = await GetJob(request.ByEmail, request.JobId);
        if (stored?.AbortRequested != true)
            return false;
        request.AbortRequested = true;
        return true;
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
            OnMonth = (_, from) =>
            {
                if (from == ExportRowSource.MonthSource.Archive)
                    months.FromArchive++;
                else if (from == ExportRowSource.MonthSource.ArchiveAndScylla)
                    months.Merged++;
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

        // a stop that arrived after the last check must not be overwritten with Done (the file is removed with its day)
        if (await StopStored(request))
            throw new OperationCanceledException("Export stopped by the user");

        request.S3Key = key;
        request.SignedUrl = null;
        request.SignedUrlExpiresAt = null;
        request.Status = ExportStatus.Done;
        request.RowCount = rowCount;
        request.Error = null;
        request.CompletedAt = DateTime.UtcNow;
        await Save(request);

        logger.LogInformation("Completed export job {JobId}: {Rows} rows, {Bytes} bytes, months: {ArchiveMonths} from the archive, {MergedMonths} archive plus Scylla, {LiveMonths} from Scylla",
            request.JobId, rowCount, bytes, months.FromArchive, months.Merged, months.FromLive);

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

        // columns and filters are checked now, not when the job runs
        _ = new ExportCsvWriter(request.Columns);
        try
        {
            queryService.CompileFilter(ItemFilters(request.Filters));
        }
        catch (CoflnetException)
        {
            throw;
        }
        catch (Exception e)
        {
            throw new CoflnetException("invalid_filter", "One of the filters is not supported: " + e.Message.Truncate(200));
        }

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
        pendingJobs.Add(request.JobId, request.ByEmail, request.RequestedAt);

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

        // the flag first, then the token: Run registers its token before it checks the flag, so one of the two sees the other
        job.AbortRequested = true;
        if (knownJobs.TryGetValue(jobId, out var local))
            local.AbortRequested = true;
        pendingJobs.Remove(jobId);
        if (running.TryGetValue(jobId, out var cancel))
        {
            // stored now, so a restart before Run() saves Aborted does not run the job again
            await Save(local ?? job);
            cancel.Cancel();
            return;
        }
        if (job.Status == ExportStatus.InProgress)
        {
            // running on another pod: it sees the stored flag within StopPollInterval; if that pod is gone, the next rescan closes the job
            await Save(job);
            return;
        }

        job.Status = ExportStatus.Aborted;
        job.CompletedAt = DateTime.UtcNow;
        if (local != null)
        {
            local.Status = job.Status;
            local.CompletedAt = job.CompletedAt;
            knownJobs.TryRemove(jobId, out _);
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
    /// set to when the file expires; both null unless the job is done and has a file. This internal API still returns the whole job
    /// (email, webhook url, S3 key); SkyApi passes on only <c>ArchiveExportSummary</c>.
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
    /// Takes over stored jobs this instance does not know. The first pass (after <see cref="recoveryDelay"/>, when the old pod of a rolling
    /// update stopped) also runs interrupted jobs (InProgress) once more; a job interrupted a second time fails, so an export that kills the
    /// service can not loop. Later passes every <see cref="RescanInterval"/> only queue pending jobs, e.g. ones the old pod accepted late.
    /// Aborted-but-unfinished jobs are closed as Aborted.
    /// </summary>
    private async Task RecoverLoop(CancellationToken stoppingToken)
    {
        try
        {
            await Task.Delay(recoveryDelay, stoppingToken);
            var first = true;
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await Recover(first);
                    first = false;
                }
                catch (Exception e)
                {
                    logger.LogError(e, "Could not recover export jobs");
                }
                await Task.Delay(RescanInterval, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task Recover(bool takeOverRunning)
    {
        var jobs = (await exportJobs.ExecuteAsync())
            .Where(j => j.Status == ExportStatus.Pending || j.Status == ExportStatus.InProgress)
            .OrderBy(j => j.RequestedAt)
            .ToList();
        var queued = 0;
        foreach (var job in jobs)
        {
            if (knownJobs.ContainsKey(job.JobId) || running.ContainsKey(job.JobId))
                continue;
            if (job.AbortRequested)
            {
                await Finish(job, ExportStatus.Aborted, null);
                continue;
            }
            if (job.Status == ExportStatus.InProgress)
            {
                if (!takeOverRunning)
                    continue;
                if (job.Error == InterruptedMarker)
                {
                    await Finish(job, ExportStatus.Failed, "The export was interrupted twice, please start it again with a shorter time range");
                    continue;
                }
                job.Status = ExportStatus.Pending;
                job.Error = InterruptedMarker;
                await Save(job);
            }
            knownJobs[job.JobId] = job;
            pendingJobs.Add(job.JobId, job.ByEmail, job.RequestedAt);
            queued++;
        }
        if (queued > 0)
            logger.LogInformation("Recovered {Count} export jobs", queued);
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

    /// <summary>Stores the job; download links are signed on read and never stored. Rows expire after 30 days.</summary>
    private Task Save(ExportRequest request) => exportJobs.Insert(request.ForStorage()).SetTTL(JobTtlSeconds).ExecuteAsync();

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
        public int Merged;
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
