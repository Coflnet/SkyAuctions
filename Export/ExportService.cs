using Coflnet.Sky.Auctions.Archive;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RestSharp;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Runs archive exports one at a time: the ended auctions of a tag in a time range are read month by month (archive v2 where it has the
/// month, MariaDB otherwise), filtered, and streamed as CSV into the bucket under <see cref="ExportRetention.Prefix"/>.
/// The file can be downloaded through a link signed on every read for <see cref="ExportRetention.Duration"/> after the export finished,
/// and is deleted afterwards. Jobs live in Redis; pending and interrupted jobs are picked up again after a restart.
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

    private readonly IExportJobStore jobStore;
    private readonly Func<CancellationToken, Task> importJobs;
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

    /// <summary>How often stored jobs are checked for pending ones this instance does not know (e.g. queued on the previous pod).</summary>
    private static readonly TimeSpan RescanInterval = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan StopPollInterval = TimeSpan.FromSeconds(30);

    public ExportService(
        IExportJobStore jobStore,
        IExportLive live,
        QueryService queryService,
        ILogger<ExportService> logger,
        IConfiguration config,
        S3StorageService s3 = null,
        ArchivedAuctionReader archiveReader = null,
        Func<CancellationToken, Task> importJobs = null)
    {
        this.jobStore = jobStore;
        this.importJobs = importJobs;
        this.queryService = queryService;
        this.s3 = s3;
        this.logger = logger;

        archive = archiveReader != null && archiveReader.IsEnabled ? new ReaderExportArchive(archiveReader, ScyllaArchiveOptions.From(config)) : null;
        if (archive == null)
            logger.LogWarning("Archive v2 reader is not available: exports read every month from MariaDB");
        this.live = live;

        var configuredPart = config.GetValue<int?>("S3:ExportPartSizeBytes") ?? 16 * 1024 * 1024;
        partSize = Math.Max(MultipartUploadStream.MinPartSize, configuredPart);
        // a rolling update overlaps old and new pod: wait until the old one stopped before taking over its running job
        recoveryDelay = TimeSpan.FromSeconds(config.GetValue<int?>("EXPORT:RecoveryDelaySeconds") ?? 300);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Export service started");
        if (importJobs != null)
            await importJobs(stoppingToken);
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
            var claimed = request.ForStorage();
            claimed.Status = ExportStatus.InProgress;
            if (!await jobStore.TrySave(claimed, ExportStatus.Pending, expectedAbort: false))
                return;
            request.Status = claimed.Status;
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
            if (!await Finish(request, ExportStatus.Failed, UserFacingError(e).Truncate(1024)))
            {
                if (await StopStored(request))
                    await Finish(request, ExportStatus.Aborted, null);
                return;
            }
            await SendExportFailureToDiscord(request);
        }
        finally
        {
            running.TryRemove(request.JobId, out _);
            knownJobs.TryRemove(request.JobId, out _);
        }
    }

    private async Task<bool> Finish(ExportRequest request, ExportStatus status, string error)
    {
        var finished = request.ForStorage();
        finished.Status = status;
        finished.Error = error;
        finished.CompletedAt = DateTime.UtcNow;
        if (!await jobStore.TrySave(finished, request.Status, status == ExportStatus.Aborted ? null : false))
            return false;
        request.Status = finished.Status;
        request.Error = finished.Error;
        request.CompletedAt = finished.CompletedAt;
        return true;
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

        var filters = ItemFilters(request.Filters, out var sold);
        var writer = new ExportCsvWriter(request.Columns, includeUnsold: sold != true)
        {
            Filter = queryService.CompileFilter(filters),
            Users = (request.Users ?? new List<string>())
                .Where(u => !string.IsNullOrWhiteSpace(u))
                .Select(ExportCsvWriter.Normalize)
                .ToHashSet(),
            UniqueItems = request.Flags.HasFlag(ExportFlags.UniqueItems),
        };

        var key = ExportRetention.Key(request.JobId, DateTime.UtcNow);
        var fileName = ExportRetention.FileName(request.ItemTag, request.Start, request.End);
        var months = new MonthTally();
        var source = new ExportRowSource(archive, live, queryService.ScyllaExportSource)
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
                rowCount = await writer.WriteAsync(source.ReadEndedAsync(request.ItemTag, request.Start, request.End, sold, ct), text, ct);
            }
            await upload.CompleteAsync();
            bytes = upload.BytesWritten;
        }

        // a stop that arrived after the last check must not be overwritten with Done (the file is removed with its day)
        if (await StopStored(request))
            throw new OperationCanceledException("Export stopped by the user");

        var done = request.ForStorage();
        done.S3Key = key;
        done.Status = ExportStatus.Done;
        done.RowCount = rowCount;
        done.Error = null;
        done.CompletedAt = DateTime.UtcNow;
        if (!await jobStore.TrySave(done, ExportStatus.InProgress, expectedAbort: false))
        {
            if (await StopStored(request))
                throw new OperationCanceledException("Export stopped by the user");
            return;
        }

        logger.LogInformation("Completed export job {JobId}: {Rows} rows, {Bytes} bytes, months: {ArchiveMonths} from the archive, {MergedMonths} archive plus Scylla, {LiveMonths} from MariaDB",
            request.JobId, rowCount, bytes, months.FromArchive, months.Merged, months.FromLive);

        await SendExportSuccessToDiscord(done, Sign);
    }

    public async Task<ExportRequest> RequestExport(ExportRequest request)
    {
        request.ByEmail = NormalizeEmail(request.ByEmail);
        if (string.IsNullOrWhiteSpace(request.ByEmail))
            throw new CoflnetException("missing_email", "ByEmail is required");

        request.ItemTag = request.ItemTag?.Trim();
        if (string.IsNullOrWhiteSpace(request.ItemTag))
            throw new CoflnetException("missing_item", "ItemTag is required");

        var webhook = GetDiscordWebhookUri(request.DiscordWebhookUrl);
        if (webhook == null && !string.IsNullOrWhiteSpace(request.DiscordWebhookUrl))
            throw new CoflnetException("invalid_webhook", "The Discord webhook url has to look like https://discord.com/api/webhooks/...");
        request.DiscordWebhookUrl = webhook?.AbsoluteUri;

        // columns and filters are checked now, not when the job runs
        _ = new ExportCsvWriter(request.Columns);
        try
        {
            // Store the canonical key used by the exports page.
            var outcome = request.Filters?.Keys.SingleOrDefault(k => k.Trim().Equals("Sold", StringComparison.OrdinalIgnoreCase));
            if (outcome != null && request.Filters.Remove(outcome, out var value))
                request.Filters["Sold"] = value?.Trim();
            queryService.CompileFilter(ItemFilters(request.Filters, out var sold));
            if (sold != true)
                request.Flags &= ~ExportFlags.UniqueItems;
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

        if (!await jobStore.TrySave(request, null))
            throw new InvalidOperationException("The generated export job ID already exists");
        knownJobs[request.JobId] = request;
        pendingJobs.Add(request.JobId, request.ByEmail, request.RequestedAt);

        await SendExportQueuedToDiscord(request);

        return request;
    }

    /// <summary>Every job of the user, newest first; finished ones carry a freshly signed download link until they expire.</summary>
    public async Task<IEnumerable<ExportRequest>> GetJobs(string email)
    {
        var jobs = await jobStore.GetJobs(NormalizeEmail(email));
        var now = DateTime.UtcNow;
        return jobs.Select(j => WithDownloadLink(j, now, Sign)).ToList();
    }

    public async Task<IEnumerable<ExportRequest>> GetScheduled(string email)
    {
        var jobs = await jobStore.GetJobs(NormalizeEmail(email));
        return jobs.Where(j => IsActive(j.Status));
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
        while (true)
        {
            var job = await GetJob(email, jobId);
            if (job == null)
                throw new CoflnetException("not_found", "Export job not found");
            var status = job.Status;
            if (!IsActive(status))
                throw new CoflnetException("not_abortable", "Only waiting or running exports can be aborted");

            job.AbortRequested = true;
            if (status == ExportStatus.Pending)
            {
                job.Status = ExportStatus.Aborted;
                job.CompletedAt = DateTime.UtcNow;
            }
            // If a worker just claimed the job, retry and leave the abort flag for that worker.
            if (!await jobStore.TrySave(job, status))
                continue;

            pendingJobs.Remove(jobId);
            if (status == ExportStatus.Pending)
                knownJobs.TryRemove(jobId, out _);
            else if (knownJobs.TryGetValue(jobId, out var local))
                local.AbortRequested = true;
            if (running.TryGetValue(jobId, out var cancel))
            {
                try
                {
                    cancel.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // The worker already exited. The persisted flag still covers recovery.
                }
            }
            return;
        }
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

        var status = job.Status;
        job.SignedUrl = null;
        job.SignedUrlExpiresAt = null;
        job.Status = ExportStatus.Deleted;
        job.CompletedAt ??= DateTime.UtcNow;

        await jobStore.TrySave(job, status);
    }

    /// <summary>
    /// <paramref name="job"/> with <see cref="ExportRequest.SignedUrl"/> signed for the time left and <see cref="ExportRequest.SignedUrlExpiresAt"/>
    /// set to when the file expires; both null unless the job is done and has a file.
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

    /// <summary>Time and sale status are applied by the stores. Omitted Sold keeps existing exports sold-only.</summary>
    internal static Dictionary<string, string> ItemFilters(Dictionary<string, string> filters, out bool? sold)
    {
        var items = (filters ?? new Dictionary<string, string>())
            .Where(kv => !kv.Key.Trim().Equals("EndAfter", StringComparison.OrdinalIgnoreCase)
                      && !kv.Key.Trim().Equals("EndBefore", StringComparison.OrdinalIgnoreCase))
            .ToDictionary(kv => kv.Key, kv => kv.Value);
        sold = true;
        if (items.Remove("Sold", out var value))
            sold = value?.ToLowerInvariant() switch
            {
                "true" => true,
                "false" => false,
                "all" => null,
                _ => throw new CoflnetException("invalid_filter", "Sold must be true, false or all")
            };
        return items;
    }

    /// <summary>Only Discord webhooks are called: anything else would let a user make this service request any url.</summary>
    internal static Uri GetDiscordWebhookUri(string url)
    {
        if (!Uri.TryCreate(url?.Trim(), UriKind.Absolute, out var uri) || !uri.IsWellFormedOriginalString()
            || uri.Host is not ("discord.com" or "discordapp.com" or "ptb.discord.com" or "canary.discord.com"))
            return null;

        // AbsolutePath would silently resolve dot segments and decode escaped token characters.
        const string webhook = @"\A(?i:https://[a-z.]+)(?::443)?/api/(?:v[0-9]+/)?webhooks/[0-9]+/[A-Za-z0-9_-]+(?:\?[^#]*)?\z";
        if (!Regex.IsMatch(uri.OriginalString, webhook, RegexOptions.NonBacktracking))
            return null;

        return uri.Host == "discordapp.com" ? new UriBuilder(uri) { Host = "discord.com" }.Uri : uri;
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

    internal async Task Recover(bool takeOverRunning)
    {
        var jobs = (await jobStore.GetActiveJobs()).OrderBy(j => j.RequestedAt);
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
                if (!await jobStore.TrySave(job, ExportStatus.InProgress, expectedAbort: false))
                    continue;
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

    private Task<ExportRequest> GetJob(string email, Guid jobId) => jobStore.GetJob(NormalizeEmail(email), jobId);

    internal static string NormalizeEmail(string email) => (email ?? string.Empty).Trim().ToLowerInvariant();
    internal static bool IsActive(ExportStatus status) => status is ExportStatus.Pending or ExportStatus.InProgress;

    internal async Task SendDiscordWebhook(ExportRequest job, string content, string context, RestClientOptions options = null)
    {
        if (string.IsNullOrWhiteSpace(job.DiscordWebhookUrl))
            return;

        try
        {
            var uri = GetDiscordWebhookUri(job.DiscordWebhookUrl);
            if (uri == null)
            {
                logger.LogWarning("Skipping invalid {Context} webhook for export job {JobId}", context, job.JobId);
                return;
            }

            options ??= new RestClientOptions();
            options.FollowRedirects = false;
            options.Timeout = TimeSpan.FromSeconds(20);
            using var client = new RestClient(options);
            var webhookRequest = new RestRequest(uri, Method.Post)
                .AddJsonBody(new { content, allowed_mentions = new { parse = Array.Empty<string>() } });
            var response = await client.ExecuteAsync(webhookRequest);
            if (!response.IsSuccessful)
                logger.LogError("Failed to send {Context} webhook for export job {JobId} with status {Status}, response status {ResponseStatus} and exception {ExceptionType}",
                    context, job.JobId, response.StatusCode, response.ResponseStatus, response.ErrorException?.GetType().Name);
        }
        catch (Exception e)
        {
            // Transport exceptions can include the full webhook credential.
            logger.LogError("Failed to send {Context} webhook for export job {JobId} ({ExceptionType})",
                context, job.JobId, e.GetType().Name);
        }
    }

    private Task SendExportQueuedToDiscord(ExportRequest request)
    {
        var content = $"Export of {request.ItemTag} queued (job {request.JobId}). Follow it on https://sky.coflnet.com/exports";
        return SendDiscordWebhook(request, content, "queued");
    }

    internal async Task SendExportSuccessToDiscord(ExportRequest request, Func<string, TimeSpan, string> sign, RestClientOptions options = null)
    {
        if (string.IsNullOrWhiteSpace(request.DiscordWebhookUrl))
            return;

        try
        {
            WithDownloadLink(request, DateTime.UtcNow, sign);
        }
        catch (Exception e)
        {
            logger.LogError("Failed to sign download link for export job {JobId} ({ExceptionType})", request.JobId, e.GetType().Name);
        }

        await SendDiscordWebhook(request, ExportSuccessMessage(request), "success", options);
    }

    internal static string ExportSuccessMessage(ExportRequest request)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"Export of {request.ItemTag} finished: {request.RowCount} rows");
        if (!string.IsNullOrEmpty(request.SignedUrl) && request.SignedUrlExpiresAt is DateTime expires)
            sb.AppendLine($"Download (until <t:{new DateTimeOffset(expires).ToUnixTimeSeconds()}:f>): {request.SignedUrl}");
        sb.AppendLine("All your exports: https://sky.coflnet.com/exports");
        return sb.ToString();
    }

    private Task SendExportFailureToDiscord(ExportRequest request)
    {
        var content = $"Export of {request.ItemTag} failed (job {request.JobId}): {request.Error}";
        return SendDiscordWebhook(request, content, "failure");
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

        internal ExportRequest ForResponse()
        {
            var copy = (ExportRequest)MemberwiseClone();
            var uri = GetDiscordWebhookUri(DiscordWebhookUrl);
            // Replace the last path segment and discard the entire query.
            copy.DiscordWebhookUrl = uri == null ? null : new Uri(uri, "***").AbsoluteUri;
            return copy;
        }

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
