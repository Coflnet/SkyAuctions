using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Coflnet.Sky.Auctions.Services;
using Coflnet.Sky.Core.Archive;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;

namespace Coflnet.Sky.Auctions.Archive;

public class ScyllaArchiveOptionsTests
{
    private static IConfiguration Config(params (string key, string value)[] values)
    {
        var dict = new Dictionary<string, string>();
        foreach (var (key, value) in values)
            dict["ARCHIVE:" + key] = value;
        return new ConfigurationBuilder().AddInMemoryCollection(dict).Build();
    }

    [Test]
    public void DefaultsCoverTheScyllaOnlyMonths()
    {
        var o = ScyllaArchiveOptions.From(Config());
        Assert.That(o.Enabled, Is.False);
        Assert.That((o.OldestMonth, o.NewestMonth), Is.EqualTo((201907, 202103)));
        Assert.That(o.PageSize, Is.EqualTo(500));
        Assert.That(o.EffectiveMaxPart, Is.EqualTo(254), "archived_months.parts is a tinyint part count");
        Assert.That((o.ImportWaitMinutes, o.IdlePauseMinutes), Is.EqualTo((5, 60)));
    }

    [Test]
    public void ShippedAppsettings_MatchTheCodeDefaults()
    {
        // appsettings.json wins over the code defaults (SkyIndexer shipped stale values once, see its ArchiveOptionsTests)
        var dir = new System.IO.DirectoryInfo(System.AppContext.BaseDirectory);
        string path = null;
        for (; dir != null && path == null; dir = dir.Parent)
        {
            var candidate = System.IO.Path.Combine(dir.FullName, "appsettings.json");
            if (System.IO.File.Exists(candidate) && System.IO.File.Exists(System.IO.Path.Combine(dir.FullName, "SkyAuctions.csproj")))
                path = candidate;
        }
        Assert.That(path, Is.Not.Null, "appsettings.json next to SkyAuctions.csproj not found");
        var configuration = new ConfigurationBuilder().AddJsonFile(path).Build();
        Assert.That(configuration.GetSection("ARCHIVE").Exists(), Is.True, "ARCHIVE section shipped");
        var shipped = ScyllaArchiveOptions.From(configuration);
        Assert.That(shipped, Is.EqualTo(new ScyllaArchiveOptions()));
    }

    [Test]
    public void OverridesAreParsed_InvalidValuesFallBack()
    {
        var o = ScyllaArchiveOptions.From(Config(("ENABLED", "true"), ("NEWEST_MONTH", "2020-12"), ("PAGE_SIZE", "nope"), ("MAX_PART", "999"), ("PAGE_RETRIES", "-3")));
        Assert.That(o.Enabled, Is.True);
        Assert.That(o.NewestMonth, Is.EqualTo(202012));
        Assert.That(o.PageSize, Is.EqualTo(500));
        Assert.That(o.EffectiveMaxPart, Is.EqualTo(254));
        Assert.That(o.PageRetries, Is.Zero);
    }

    [Test]
    public void SweepNewestMonth_ExtendsSweepAndAudit_ButNotTheMonthsExportsReadScyllaFor()
    {
        var config = Config(("NEWEST_MONTH", "2024-02"), ("SWEEP_NEWEST_MONTH", "2026-11"));
        Assert.That(ScyllaArchiveOptions.ForSweep(config).NewestMonth, Is.EqualTo(202611));
        Assert.That(ScyllaArchiveAuditOptions.From(config).NewestMonth, Is.EqualTo(202611));
        Assert.That(ScyllaArchiveOptions.From(config).NewestMonth, Is.EqualTo(202402), "ExportService passes these options to ReaderExportArchive");
        Assert.That(ScyllaArchiveOptions.ForSweep(Config(("NEWEST_MONTH", "2024-02"), ("SWEEP_NEWEST_MONTH", ""))).NewestMonth, Is.EqualTo(202402));
    }

    [TestCase("2026-13")]
    [TestCase("nope")]
    [TestCase("2019-06", Description = "before OLDEST_MONTH")]
    public void UnusableSweepNewestMonth_IsLoggedAndIgnored(string value)
    {
        var config = Config(("NEWEST_MONTH", "2024-02"), ("SWEEP_NEWEST_MONTH", value));
        var log = new ListLogger<ScyllaArchiveSweep>();

        Assert.That(ScyllaArchiveOptions.ForSweep(config, log).NewestMonth, Is.EqualTo(202402));
        Assert.That(ScyllaArchiveAuditOptions.From(config).NewestMonth, Is.EqualTo(202402));

        Assert.That(log.Entries.Single().message, Does.Contain("SWEEP_NEWEST_MONTH=" + value));
    }

    [Test]
    public void ScanConsistency_IsParsed_AndAnUnknownLevelIsLogged()
    {
        Assert.That(ScyllaArchiveOptions.From(Config(("SCAN_CONSISTENCY", "ALL"))).ScanConsistency, Is.EqualTo(global::Cassandra.ConsistencyLevel.All));
        var log = new ListLogger<ScyllaArchiveSweep>();
        Assert.That(ScyllaArchiveOptions.ForSweep(Config(("SCAN_CONSISTENCY", "EVERY")), log).ScanConsistency, Is.EqualTo(global::Cassandra.ConsistencyLevel.LocalOne));
        Assert.That(log.Entries.Single().message, Does.Contain("SCAN_CONSISTENCY=EVERY"));
    }

    [Test]
    public async Task ExportService_DoesNotWaitForScyllaRowsOfMonthsOnlyTheSweepRangeCovers()
    {
        const int month = 202410;
        var store = new InMemoryAuctionBlobStore();
        await store.WriteIndexAsync(new ArchivedTagIndex { Tag = "HYPERION" }.Upsert(new ArchivedMonthEntry
        {
            Month = month, Parts = 1, Rows = 1, SoldRows = 1, PartSha256 = new List<string> { "x" }, Source = ArchivedAuctionBlock.SourceMariaDb,
        }));
        var reader = new ArchivedAuctionReader(store, new InMemoryLocationLookup(), NullLogger.Instance);
        var service = new ExportService(null, null, null, NullLogger<ExportService>.Instance,
            Config(("NEWEST_MONTH", "2024-02"), ("SWEEP_NEWEST_MONTH", "2026-11")), archiveReader: reader);
        var archive = (IExportArchive)typeof(ExportService).GetField("archive", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(service);

        // with the sweep's range this would ask MariaDB for scylla_at (not available here) and read Scylla
        Assert.That((await archive.ArchivedMonthsAsync("HYPERION", default))[month], Is.True);
    }
}
