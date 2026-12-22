using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;
using static Coflnet.Sky.Auctions.Services.ExportService;

namespace Coflnet.Sky.Auctions.Services;

public class ExportJobStoreTests
{
    [Test]
    public void KeysNormalizeEmailsAndSeparateUsers()
    {
        var id = Guid.NewGuid();
        var key = RedisExportJobStore.JobKey(" Example@Example.com ", id);
        Assert.That(key, Is.EqualTo(RedisExportJobStore.JobKey("example@example.com", id)));
        Assert.That(key, Is.Not.EqualTo(RedisExportJobStore.JobKey("another@example.com", id)));
        Assert.That(key, Does.StartWith("auctions_export:v1:").And.EndWith(id.ToString("N")));
        Assert.That(RedisExportJobStore.UserKey(" Example@Example.com "), Is.EqualTo(RedisExportJobStore.UserKey("example@example.com")));
        Assert.That(RedisExportJobStore.ImportMarker, Is.EqualTo("auctions_export:v1:imported_cassandra"));
    }

    [Test]
    public void SerializationKeepsJobStateAndOmitsDownloadLinks()
    {
        var job = new ExportRequest
        {
            JobId = Guid.NewGuid(),
            ByEmail = "user@example.com",
            RequestedAt = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc),
            ItemTag = "HYPERION",
            Filters = new() { ["Reforge"] = "heroic" },
            Users = new() { "abc" },
            Columns = new() { "full" },
            Flags = ExportFlags.UniqueItems,
            Status = ExportStatus.Done,
            AbortRequested = true,
            CompletedAt = DateTime.UtcNow,
            S3Key = "exports/job.csv",
            SignedUrl = "https://example.com/signed",
            SignedUrlExpiresAt = DateTime.UtcNow.AddDays(7)
        };

        var raw = RedisExportJobStore.Serialize(job);
        var stored = RedisExportJobStore.Deserialize(raw);

        Assert.That(raw, Does.Not.Contain("SignedUrl"));
        // the compare-and-set script reads these two fields by name, Status as a number and AbortRequested as a boolean
        Assert.That(raw, Does.Contain($"\"Status\":{(int)ExportStatus.Done}"));
        Assert.That(raw, Does.Contain("\"AbortRequested\":true"));
        Assert.That(stored, Is.EqualTo(job.ForStorage()).UsingPropertiesComparer());
    }

    internal sealed class InMemoryJobs : IExportJobStore
    {
        private readonly Dictionary<(string Email, Guid JobId), string> rows = new();
        public int ActiveReads { get; private set; }
        public Action<ExportRequest> OnSave { get; set; }

        public Task<IReadOnlyList<ExportRequest>> GetJobs(string email) => Task.FromResult<IReadOnlyList<ExportRequest>>(
            rows.Where(r => r.Key.Email == email).Select(r => RedisExportJobStore.Deserialize(r.Value))
                .OrderByDescending(j => j.RequestedAt).ToList());

        public Task<ExportRequest> GetJob(string email, Guid jobId) => Task.FromResult(
            rows.TryGetValue((email, jobId), out var raw) ? RedisExportJobStore.Deserialize(raw) : null);

        public Task<IReadOnlyList<ExportRequest>> GetActiveJobs()
        {
            ActiveReads++;
            return Task.FromResult<IReadOnlyList<ExportRequest>>(rows.Values.Select(RedisExportJobStore.Deserialize)
                .Where(j => IsActive(j.Status)).ToList());
        }

        public async Task<bool> TrySave(ExportRequest job, ExportStatus? expectedStatus, bool? expectedAbort = null)
        {
            OnSave?.Invoke(job);
            var current = await GetJob(job.ByEmail, job.JobId);
            if (current?.Status != expectedStatus || (expectedAbort != null && current?.AbortRequested != expectedAbort))
                return false;
            rows[(job.ByEmail, job.JobId)] = RedisExportJobStore.Serialize(job);
            return true;
        }
    }

    private const string Email = "user@example.com";
    private static ExportService NewService(InMemoryJobs store)
    {
        var config = new ConfigurationBuilder().Build();
        var query = new QueryService(null, NullLogger<QueryService>.Instance, null, null, config);
        return new ExportService(store, null, query, NullLogger<ExportService>.Instance, config);
    }

    private static ExportRequest Job(ExportStatus status = ExportStatus.Pending) => new()
    {
        ByEmail = Email,
        JobId = Guid.NewGuid(),
        RequestedAt = DateTime.UtcNow,
        ItemTag = "HYPERION",
        Start = new DateTime(2026, 11, 1),
        End = new DateTime(2026, 12, 1),
        Status = status
    };

    [Test]
    public async Task InvalidWebhookIsRejectedBeforeQueueing()
    {
        var store = new InMemoryJobs();
        using var service = NewService(store);
        var request = Job();
        request.DiscordWebhookUrl = "https://discord.com/api/webhooks/1/abc/messages";

        var error = Assert.ThrowsAsync<CoflnetException>(() => service.RequestExport(request));
        Assert.That(error.Slug, Is.EqualTo("invalid_webhook"));
        Assert.That(await store.GetJobs(Email), Is.Empty);
    }

    [Test]
    public async Task AllJobListsMaskWebhookTokensAndDiscardQueriesWithoutChangingStoredJobs()
    {
        var store = new InMemoryJobs();
        using var service = NewService(store);
        var controller = new ExportController(service);
        var pending = Job();
        var done = Job(ExportStatus.Done);
        const string prefix = "https://ptb.discord.com/api/v10/webhooks/123/";
        pending.DiscordWebhookUrl = done.DiscordWebhookUrl = prefix + "example?thread_id=456";
        await store.TrySave(pending, null);
        await store.TrySave(done, null);

        var masked = prefix + "***";
        Assert.That((await controller.GetJobs(Email)).Select(j => j.DiscordWebhookUrl), Is.EqualTo(new[] { masked, masked }));
        Assert.That((await controller.LegacyGetExport(Email)).Select(j => j.DiscordWebhookUrl), Is.EqualTo(new[] { masked, masked }));
        Assert.That((await controller.GetScheduled(Email)).Single().DiscordWebhookUrl, Is.EqualTo(masked));
        Assert.That((await controller.GetExports(Email)).Single().DiscordWebhookUrl, Is.EqualTo(masked));
        Assert.That((await store.GetJob(Email, pending.JobId)).DiscordWebhookUrl, Is.EqualTo(pending.DiscordWebhookUrl));
    }

    [TestCase(null)]
    [TestCase("https://discord.com/api/webhooks/123/example/messages")]
    public void MissingOrMalformedWebhooksAreOmittedFromResponses(string url)
    {
        var job = Job();
        job.DiscordWebhookUrl = url;
        Assert.That(job.ForResponse().DiscordWebhookUrl, Is.Null);
        Assert.That(job.DiscordWebhookUrl, Is.EqualTo(url));
    }

    [Test]
    public async Task ASecondPodCanListAndAbortAPendingJob()
    {
        var store = new InMemoryJobs();
        var old = Job(ExportStatus.Done);
        old.RequestedAt = old.RequestedAt.AddDays(-1);
        await store.TrySave(old, null);
        using var first = NewService(store);
        using var second = NewService(store);
        var request = Job();
        request.ByEmail = " USER@Example.com ";
        var job = await first.RequestExport(request);

        Assert.That((await second.GetJobs(request.ByEmail)).Select(j => j.JobId), Is.EqualTo(new[] { job.JobId, old.JobId }));
        await second.AbortScheduled(request.ByEmail, job.JobId);
        Assert.That((await store.GetJob(Email, job.JobId)).Status, Is.EqualTo(ExportStatus.Aborted));
        Assert.That(await first.GetScheduled(Email), Is.Empty);
    }

    [Test]
    public async Task AnAbortRacingWithAnotherPodsClaimLeavesAnAbortFlag()
    {
        var store = new InMemoryJobs();
        var job = Job();
        await store.TrySave(job, null);
        using var service = NewService(store);
        store.OnSave = candidate =>
        {
            store.OnSave = null;
            job.Status = ExportStatus.InProgress;
            Assert.That(store.TrySave(job, ExportStatus.Pending, false).GetAwaiter().GetResult(), Is.True);
        };

        await service.AbortScheduled(Email, job.JobId);

        var stored = await store.GetJob(Email, job.JobId);
        Assert.That(stored.Status, Is.EqualTo(ExportStatus.InProgress));
        Assert.That(stored.AbortRequested, Is.True);
        Assert.That(await store.TrySave(job, ExportStatus.InProgress, false), Is.False);
    }

    [Test]
    public async Task RecoveryUsesActiveJobsAndClosesStopsAndRepeatedInterruptions()
    {
        var store = new InMemoryJobs();
        var running = Job(ExportStatus.InProgress);
        var stopped = Job(ExportStatus.InProgress);
        stopped.AbortRequested = true;
        var retried = Job(ExportStatus.InProgress);
        retried.Error = InterruptedMarker;
        foreach (var job in new[] { running, stopped, retried })
            await store.TrySave(job, null);
        using var service = NewService(store);

        await service.Recover(takeOverRunning: false);
        Assert.That((await store.GetJob(Email, stopped.JobId)).Status, Is.EqualTo(ExportStatus.Aborted));
        Assert.That((await store.GetJob(Email, running.JobId)).Status, Is.EqualTo(ExportStatus.InProgress));

        await service.Recover(takeOverRunning: true);
        var requeued = await store.GetJob(Email, running.JobId);
        Assert.That(requeued.Status, Is.EqualTo(ExportStatus.Pending));
        Assert.That(requeued.Error, Is.EqualTo(InterruptedMarker));
        Assert.That((await store.GetJob(Email, retried.JobId)).Status, Is.EqualTo(ExportStatus.Failed));
        Assert.That(store.ActiveReads, Is.EqualTo(2));
    }
}
