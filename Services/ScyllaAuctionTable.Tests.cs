using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using Cassandra;
using Cassandra.Data.Linq;
using Coflnet.Sky.Auctions.Archive;
using Coflnet.Sky.Auctions.Controllers;
using Coflnet.Sky.Auctions.Models;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;
using Coflnet.Sky.Filter;
using Coflnet.Sky.PlayerName.Client.Api;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
using NUnit.Framework;

using ISession = Cassandra.ISession;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// The SCYLLA_AUCTIONS settings: what is written, created and read in the four combinations, and that every endpoint SkyApi uses
/// answers the same with writes off and with both off.
/// </summary>
public class ScyllaAuctionTableTests
{
    private const string Tag = "HYPERION";
    private const int Sep = 202009;
    private static readonly Guid Player = Guid.Parse("00000000000000000000000000000abc");
    private static readonly DateTime SepStart = new(2020, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>write setting, read setting</summary>
    private static readonly object[] Combinations =
    {
        new object[] { true, true }, new object[] { false, true }, new object[] { true, false }, new object[] { false, false }
    };

    [SetUp]
    public void SetUp() => PlayerOptOut.ResetMemory();

    [TearDown]
    public void TearDown() => PlayerOptOut.ResetMemory();

    /// <summary>Tables can be mapped with it, the cluster is never connected.</summary>
    private static readonly ISession Unconnected = Mock.Of<ISession>(s => s.Cluster == Cluster.Builder().AddContactPoint("127.0.0.1").Build());

    /// <summary>Scylla with its queries replaced; the real <c>AuctionsTable</c> stays, so a forgotten read with reads off throws.</summary>
    private class FakeScylla : ScyllaService
    {
        public readonly List<string> Created = new();
        public readonly List<string> Reads = new();
        public readonly List<SaveAuction> Inserted = new();
        public readonly List<SaveBids> InsertedBids = new();
        public List<SaveAuction> Rows = new();

        public FakeScylla(bool write, bool read, IMariaDbAuctions mariaDb = null)
            : base(Unconnected, NullLogger<ScyllaService>.Instance, new FilterEngine(null), tableOptions: new(write, read), mariaDb: mariaDb) { }

        protected override Task CreateTable<T>(Table<T> table)
        {
            Created.Add(table.Name);
            return Task.CompletedTask;
        }

        internal override Task InsertAuctionsOfTag(IEnumerable<SaveAuction> auctions)
        {
            lock (Inserted) Inserted.AddRange(auctions);
            return Task.CompletedTask;
        }

        internal override Task InsertBids(IEnumerable<SaveBids> bids)
        {
            lock (InsertedBids) InsertedBids.AddRange(bids);
            return Task.CompletedTask;
        }

        internal override Task<ScyllaAuction[]> FindRows(long uid)
        {
            Reads.Add("uuid");
            return Task.FromResult(Rows.Where(r => r.UId == uid).Select(ToCassandra).ToArray());
        }

        internal override Task<List<SaveAuction>> GetPlayerFromScylla(Guid playerUuid, DateTime before, int amount)
        {
            Reads.Add("player");
            return Task.FromResult(Rows.Take(amount).ToList());
        }

        internal override Task<List<SaveAuction>> GetSoldFromScylla(string itemTag, double days)
        {
            Reads.Add("sold");
            return Task.FromResult(Rows.ToList());
        }
    }

    private class FakeMariaDb : IMariaDbAuctions
    {
        public List<SaveAuction> Rows = new();
        public int Reads;

        public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime from, DateTime to, bool? sold, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            Reads++;
            foreach (var row in Rows.Where(r => r.Tag == tag && r.End >= from && r.End < to && (sold == null || (r.HighestBidAmount > 0) == sold)).OrderByDescending(r => r.End))
                yield return row;
        }

        public Task<List<SaveAuction>> ReadPlayerAsync(Guid player, DateTime before, int amount)
        {
            Reads++;
            return Task.FromResult(Rows.Where(r => r.End < before).OrderByDescending(r => r.End).Take(amount).ToList());
        }
    }

    /// <summary>Uuid lookup with only the MariaDB tier replaced.</summary>
    private class Lookup(ScyllaService scylla, ArchiveReadService archive, SaveAuction fromMaria)
        : UuidLookupService(null, scylla, NullLogger<UuidLookupService>.Instance, archive)
    {
        protected override Task<SaveAuction> FindInMariaDb(Guid uuid)
            => Task.FromResult(fromMaria != null && AuctionIdentity.Matches(uuid, fromMaria.Uuid) ? fromMaria : null);
    }

    private class FakeQuery : QueryService
    {
        private readonly FakeScylla scylla;

        public FakeQuery(FakeScylla scylla, IExportLive mariaDb, IExportArchive archive = null, IPlayerNameApi names = null)
            : base(scylla, NullLogger<QueryService>.Instance, new FilterEngine(null), names, new ConfigurationBuilder().Build(), mariaDb: mariaDb, archive: archive)
            => this.scylla = scylla;

        internal override IAsyncEnumerable<SaveAuction> GetSoldFromScylla(string itemTag, DateTime from, DateTime to, CancellationToken ct = default)
            => Fake();

        private async IAsyncEnumerable<SaveAuction> Fake()
        {
            await Task.Yield();
            scylla.Reads.Add("export");
            foreach (var row in scylla.Rows)
                yield return row;
        }
    }

    // AuctionService.GetId derives the uid from the first 17 characters, so the uid has to be at the front
    private static string Uuid(long uid) => uid.ToString("x16").PadRight(32, '0');

    private static SaveAuction Row(long uid, DateTime end, long price = 500) => new()
    {
        Uuid = Uuid(uid),
        UId = AuctionService.Instance.GetId(Uuid(uid)),
        Tag = Tag,
        ItemName = "Hyperion",
        End = end,
        Start = end.AddDays(-1),
        AuctioneerId = Player.ToString("N"),
        ProfileId = Player.ToString("N"),
        StartingBid = 100,
        HighestBidAmount = price,
        Count = 1,
        Tier = Tier.LEGENDARY,
        Category = Category.WEAPON,
        ItemCreatedAt = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        FlatenedNBT = new Dictionary<string, string>(),
        Bids = new List<SaveBids> { new() { Bidder = Uuid(5000), Amount = price, Timestamp = end.AddHours(-1) } },
        Enchantments = new List<Enchantment>(),
        CoopMembers = new List<UuId>(),
    };

    private static ArchivedAuctionReader ArchiveOf(params SaveAuction[] rows)
    {
        var store = new InMemoryAuctionBlobStore();
        var lookup = new InMemoryLocationLookup { Tags = { [3] = Tag } };
        var block = ArchivedAuctionBlock.FromAuctions(Tag, Sep, 0, ArchivedAuctionBlock.SourceMariaDb, rows);
        store.WriteBlockAsync(block).Wait();
        store.WriteIndexAsync(new ArchivedTagIndex { Tag = Tag }.Upsert(new ArchivedMonthEntry
        {
            Month = Sep, Parts = 1, Rows = rows.Length, SoldRows = rows.Length, PartSha256 = new List<string> { block.Sha256() },
            Source = ArchivedAuctionBlock.SourceMariaDb, VerifiedAt = SepStart.AddMonths(2),
        })).Wait();
        foreach (var row in rows)
            lookup.Locations[row.UId] = new AuctionLocation { Uid = row.UId, TagId = 3, Month = ArchiveMonths.ToIndex(Sep), Part = 0 };
        return new ArchivedAuctionReader(store, lookup, NullLogger.Instance);
    }

    private static IExportArchive ExportArchive(ArchivedAuctionReader reader, bool scyllaMerged)
        => new ReaderExportArchive(reader, null, _ => Task.FromResult(scyllaMerged ? new HashSet<int> { Sep } : new HashSet<int>()));

    private static async Task<List<SaveAuction>> ToList(IAsyncEnumerable<SaveAuction> rows)
    {
        var result = new List<SaveAuction>();
        await foreach (var row in rows)
            result.Add(row);
        return result;
    }

    // ---------------------------------------------------------------- settings, startup

    [Test]
    public void WithoutConfigurationTheTableIsWrittenAndRead()
    {
        foreach (var options in new[] { ScyllaAuctionTableOptions.From(new ConfigurationBuilder().Build()), new ScyllaAuctionTableOptions() })
            Assert.That((options.WriteEnabled, options.ReadEnabled), Is.EqualTo((true, true)));
    }

    [TestCaseSource(nameof(Combinations))]
    public void SettingsComeFromTheEnvironmentAndNothingIsWrittenWithoutReads(bool write, bool read)
    {
        const string prefix = "SCYLLA_TABLE_TEST_";
        Environment.SetEnvironmentVariable(prefix + "SCYLLA_AUCTIONS__WRITE_ENABLED", write.ToString().ToLowerInvariant());
        Environment.SetEnvironmentVariable(prefix + "SCYLLA_AUCTIONS__READ_ENABLED", read.ToString().ToLowerInvariant());
        try
        {
            var options = ScyllaAuctionTableOptions.From(new ConfigurationBuilder().AddEnvironmentVariables(prefix).Build());
            Assert.That((options.WriteEnabled, options.ReadEnabled), Is.EqualTo((write && read, read)));
        }
        finally
        {
            Environment.SetEnvironmentVariable(prefix + "SCYLLA_AUCTIONS__WRITE_ENABLED", null);
            Environment.SetEnvironmentVariable(prefix + "SCYLLA_AUCTIONS__READ_ENABLED", null);
        }
    }

    [Test]
    public void ATypoInASettingFailsTheStart()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string> { [ScyllaAuctionTableOptions.WriteKey] = "of" }).Build();
        Assert.Throws<InvalidOperationException>(() => ScyllaAuctionTableOptions.From(config));
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task StartupCreatesTheTableOnlyWithReadsOn(bool write, bool read)
    {
        var scylla = new FakeScylla(write, read);
        await scylla.Create();

        Assert.That(scylla.Created, Is.EqualTo(read ? new[] { "weekly_auctions_2", "bids", "query_archive" } : new[] { "bids", "query_archive" }));
        Assert.That(scylla.QueryArchiveTable, Is.Not.Null);
    }

    [TestCaseSource(nameof(Combinations))]
    public void TheConsumerAlwaysRunsAndJobsReadingTheTableOnlyWithReadsOn(bool write, bool read)
    {
        var services = ConfiguredServices(write, read);
        var hosted = services.Where(s => s.ServiceType == typeof(IHostedService)).Select(s => s.ImplementationType).ToList();

        Assert.That(hosted, Does.Contain(typeof(SellsCollector)));
        foreach (var job in new[] { typeof(ScyllaArchiveSweep), typeof(ScyllaArchiveAudit), typeof(ScyllaToS3BackfillService) })
            Assert.That(hosted.Contains(job), Is.EqualTo(read), job.Name);
    }

    private static IServiceCollection ConfiguredServices(bool write, bool read)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string>
        {
            [ScyllaAuctionTableOptions.WriteKey] = write.ToString(),
            [ScyllaAuctionTableOptions.ReadKey] = read.ToString(),
            ["S3:ENABLED"] = "true",
            ["S3:SERVICE_URL"] = "http://127.0.0.1:1",
            ["S3:ACCESS_KEY"] = "synthetic",
            ["S3:SECRET_KEY"] = "synthetic",
            ["S3:BUCKET_NAME"] = "synthetic",
            ["S3:BackfillScylla"] = "true",
            ["ARCHIVE:ENABLED"] = "true",
            ["ARCHIVE:AUDIT_ENABLED"] = "true",
            ["ARCHIVE:NEWEST_MONTH"] = "2024-02",
            ["ARCHIVE:SWEEP_NEWEST_MONTH"] = "2026-11",
            ["ARCHIVE:SCAN_CONSISTENCY"] = "ALL",
            ["MARIADB_VERSION"] = "10.11.6",
            ["DB_CONNECTION"] = "Server=synthetic-only",
            ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "http://127.0.0.1:4318",
            ["PLAYERNAME_BASE_URL"] = "http://127.0.0.1:1",
        }).Build();
        var services = new ServiceCollection().AddSingleton<IConfiguration>(config).AddLogging();
        new Startup(config).ConfigureServices(services);
        return services;
    }

    [TestCaseSource(nameof(Combinations))]
    public void ServicesGetTheSettingsAndTheirMariaDbAndArchiveSources(bool write, bool read)
    {
        using var provider = ConfiguredServices(write, read).AddSingleton(Mock.Of<ISession>()).AddSingleton(new FilterEngine(null)).BuildServiceProvider();

        Assert.That(provider.GetRequiredService<ScyllaService>().TableOptions.WriteEnabled, Is.EqualTo(write && read));
        Assert.That(FieldOf(provider.GetRequiredService<ScyllaService>(), "mariaDb"), Is.InstanceOf<MariaDbExportLive>());
        Assert.That(FieldOf(provider.GetRequiredService<QueryService>(), "mariaDb"), Is.InstanceOf<MariaDbExportLive>());
        Assert.That(FieldOf(provider.GetRequiredService<QueryService>(), "archive"), Is.InstanceOf<ReaderExportArchive>());
    }

    private static object FieldOf<T>(T target, string name) => typeof(T).GetField(name, BindingFlags.NonPublic | BindingFlags.Instance).GetValue(target);

    // ---------------------------------------------------------------- Kafka

    [TestCaseSource(nameof(Combinations))]
    public async Task ConsumedBatchesAlwaysStoreBidsAndSucceedSoTheirOffsetsAreCommitted(bool write, bool read)
    {
        var scylla = new FakeScylla(write, read);
        var collector = new SellsCollector(Mock.Of<IServiceScopeFactory>(), new ConfigurationBuilder().Build(), NullLogger<SellsCollector>.Instance, scylla);
        var optedOut = PlayerOptOut.LegacyPlayerUuids[0];
        var masked = Row(2, DateTime.UtcNow);
        masked.Bids[0].Bidder = optedOut;

        // the consumer commits the offsets of a batch when this returns
        await collector.InsertSells(new[] { Row(1, DateTime.UtcNow), masked });

        Assert.That(scylla.InsertedBids.Select(b => b.AuctionId), Is.EquivalentTo(new[] { Uuid(1), Uuid(2) }));
        Assert.That(scylla.InsertedBids.Any(b => b.Bidder == optedOut), Is.False);
        Assert.That(scylla.Inserted.Select(a => a.Uuid), Is.EquivalentTo(write && read ? new[] { Uuid(1), Uuid(2) } : Array.Empty<string>()));
        Assert.That(scylla.Reads, Is.Empty);
    }

    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(false, false)]
    public void WithoutWritesNoOtherPathAddsAnAuction(bool write, bool read)
    {
        var scylla = new ScyllaService(Mock.Of<ISession>(), NullLogger<ScyllaService>.Instance, null, tableOptions: new(write, read));
        // the constructor connects to Kafka
        var restore = (RestoreService)RuntimeHelpers.GetUninitializedObject(typeof(RestoreService));
        typeof(RestoreService).GetField("scyllaService", BindingFlags.NonPublic | BindingFlags.Instance).SetValue(restore, scylla);

        foreach (var call in new AsyncTestDelegate[]
        {
            () => scylla.InsertAuction(Row(1, DateTime.UtcNow)),
            () => scylla.InsertAuctionsOfTag(new[] { Row(1, DateTime.UtcNow) }),
            // would otherwise delete the MariaDB row without a copy in Scylla
            () => restore.RemoveAuction(Guid.Parse(Uuid(1))),
        })
            Assert.That(Assert.ThrowsAsync<CoflnetException>(call).Slug, Is.EqualTo("scylla_auction_writes_disabled"));
    }

    // ---------------------------------------------------------------- privacy

    [TestCaseSource(nameof(Combinations))]
    public void PrivacyUsesTheTableWhateverTheSettings(bool write, bool read)
    {
        var scylla = new FakeScylla(write, read);

        Assert.That(scylla.PrivacyAuctionsTable.Name, Is.EqualTo("weekly_auctions_2"));
        if (read)
            Assert.That(scylla.AuctionsTable, Is.SameAs(scylla.PrivacyAuctionsTable));
        else
            Assert.That(Assert.Throws<CoflnetException>(() => _ = scylla.AuctionsTable).Slug, Is.EqualTo("scylla_auction_reads_disabled"));
    }

    private class DroppedTable() : ScyllaService(Mock.Of<ISession>(), NullLogger<ScyllaService>.Instance, null, tableOptions: new(false, false))
    {
        public int Checks;
        internal override Task<bool> AuctionsTableExists()
        {
            Checks++;
            return Task.FromResult(false);
        }
    }

    [Test]
    public async Task PrivacyFindsNothingInADroppedTableInsteadOfFailing()
    {
        var scylla = new DroppedTable();
        var store = new ScyllaPlayerPrivacyStore(scylla);

        Assert.That(await store.GetAuctionsBySeller(Player, default), Is.Empty);
        Assert.That(await store.GetAuctionsByAuctionUuid(Guid.Parse(Uuid(1)), default), Is.Empty);
        Assert.That(scylla.Checks, Is.EqualTo(1));
    }

    // ---------------------------------------------------------------- SkyApi: GET /api/Auction/{uuid}

    /// <summary>The answer as SkyApi's client receives it: status, X-Total-Count and the body serialized like in Startup.</summary>
    private static async Task<(int Status, string Count, string Json)> GetAuction(FakeScylla scylla, long uid, SaveAuction inMariaDb = null, ArchiveReadService archive = null)
    {
        var controller = new AuctionController(scylla, null, new Lookup(scylla, archive, inMariaDb), archive)
        {
            ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() }
        };
        var auction = await controller.GetAuction(Uuid(uid));
        var settings = new JsonSerializerSettings { Converters = { new StringEnumConverter() } };
        return (controller.Response.StatusCode, controller.Response.Headers["X-Total-Count"].ToString(), JsonConvert.SerializeObject(auction, settings));
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task AuctionLookupOfMariaDbAndArchivedAuctionsIsTheSameInEveryCombination(bool write, bool read)
    {
        var archive = new ArchiveReadService(ArchiveOf(Row(1, SepStart.AddDays(3))));
        var scylla = new FakeScylla(write, read);

        var archived = await GetAuction(scylla, 1, archive: archive);
        var recent = await GetAuction(scylla, 2, Row(2, SepStart.AddDays(5)), archive);

        Assert.That(archived, Is.EqualTo(await GetAuction(new FakeScylla(true, true), 1, archive: archive)));
        Assert.That(recent, Is.EqualTo(await GetAuction(new FakeScylla(true, true), 2, Row(2, SepStart.AddDays(5)), archive)));
        foreach (var (answer, uid) in new[] { (archived, 1), (recent, 2) })
        {
            Assert.That((answer.Status, answer.Count), Is.EqualTo((200, "1")));
            Assert.That(answer.Json, Does.Contain(Uuid(uid)).And.Contain("\"highestBidAmount\":500").And.Contain("\"flatNbt\":{"));
        }
        Assert.That(scylla.Reads, Is.Empty);
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task AuctionLookupServesScyllaOnlyAuctionsWhileReadsAreOnAndIsNotFoundAfterwards(bool write, bool read)
    {
        var scylla = new FakeScylla(write, read) { Rows = { Row(3, SepStart.AddDays(1)) } };

        var answer = await GetAuction(scylla, 3);

        Assert.That(answer.Status, Is.EqualTo(read ? 200 : 404));
        Assert.That(answer.Json, read ? Does.Contain(Uuid(3)) : Is.EqualTo("null"));
        Assert.That(scylla.Reads, Is.EqualTo(read ? new[] { "uuid" } : Array.Empty<string>()));
        Assert.That((await GetAuction(scylla, 4)).Status, Is.EqualTo(404));
    }

    // ---------------------------------------------------------------- SkyApi: POST /export, GET /export/jobs/{email}

    private const string Email = "user@example.com";

    /// <summary>Requests an export like SkyApi, waits for the job and returns it with the uploaded CSV.</summary>
    private static async Task<(ExportService.ExportRequest Job, string Csv)> Export(FakeScylla scylla, FakeMariaDb mariaDb, ArchivedAuctionReader archive, string source, DateTime start, DateTime end, string sold = null, bool full = false)
    {
        // the merge state of a month (scylla_at) is read from MariaDB, a merged source needs no lookup
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string> { ["ARCHIVE:NEWEST_MONTH"] = source == "merged" ? "2019-08" : "2021-03" }).Build();
        string csv = null;
        var client = new Mock<IAmazonS3>();
        client.Setup(c => c.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>())).Returns((PutObjectRequest r, CancellationToken _) =>
        {
            csv = new StreamReader(r.InputStream).ReadToEnd();
            return Task.FromResult(new PutObjectResponse());
        });
        client.Setup(c => c.GetPreSignedURL(It.IsAny<GetPreSignedUrlRequest>())).Returns("https://example.com/signed");
        using var service = new ExportService(new ExportJobStoreTests.InMemoryJobs(), mariaDb, new FakeQuery(scylla, mariaDb), NullLogger<ExportService>.Instance, config,
            new S3StorageService(client.Object, config, NullLogger<S3StorageService>.Instance), archive);
        var controller = new ExportController(service);
        await controller.LegacyRequestExport(new()
        {
            ByEmail = Email, ItemTag = Tag, Start = start, End = end,
            Filters = sold == null ? null : new() { ["Sold"] = sold },
            Flags = sold == null ? ExportService.ExportFlags.None : ExportService.ExportFlags.UniqueItems,
            Columns = full ? new() { "full" } : null,
        });
        await service.StartAsync(default);
        try
        {
            for (var i = 0; i < 200; i++)
            {
                var job = (await controller.GetJobs(Email)).Single();
                if (job.Status is ExportService.ExportStatus.Done or ExportService.ExportStatus.Failed)
                    return (job, csv);
                await Task.Delay(50);
            }
            throw new TimeoutException("The export did not finish");
        }
        finally
        {
            await service.StopAsync(default);
        }
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task ExportsOfMariaDbAndArchivedMonthsAreTheSameInEveryCombination(bool write, bool read)
    {
        var archive = ArchiveOf(Row(1, SepStart.AddDays(3), 111), Row(2, SepStart.AddDays(5), 222));
        var mariaDb = new FakeMariaDb { Rows = { Row(4, SepStart.AddDays(33), 444) } };
        var scylla = new FakeScylla(write, read);

        var (job, csv) = await Export(scylla, mariaDb, archive, "merged", SepStart, SepStart.AddDays(40));

        Assert.That((job.Status, job.RowCount, job.Error), Is.EqualTo((ExportService.ExportStatus.Done, 3, (string)null)));
        Assert.That(job.SignedUrl, Is.EqualTo("https://example.com/signed"));
        Assert.That(new[] { "444", "222", "111" }.Select(price => csv.IndexOf(price, StringComparison.Ordinal)), Is.Ordered.And.All.GreaterThan(0));
        Assert.That(scylla.Reads, Is.Empty);
    }

    [TestCase(null, false, "4,2")]
    [TestCase("true", true, "4,2")]
    [TestCase("false", false, "3,1")]
    [TestCase("false", true, "3,1")]
    [TestCase("all", false, "4,3,2,1")]
    [TestCase("all", true, "4,3,2,1")]
    public async Task ExportOutcomeAppliesToBothStores(string sold, bool full, string ids)
    {
        var archive = ArchiveOf(Row(1, SepStart.AddDays(3), 0), Row(2, SepStart.AddDays(5)));
        var maria = new FakeMariaDb { Rows = { Row(3, SepStart.AddDays(32), 0), Row(4, SepStart.AddDays(33)) } };
        var (job, csv) = await Export(new FakeScylla(false, false), maria, archive, "merged", SepStart, SepStart.AddDays(40), sold, full);

        Assert.That(job.Status, Is.EqualTo(ExportService.ExportStatus.Done), job.Error);
        Assert.That(job.Flags.HasFlag(ExportService.ExportFlags.UniqueItems), Is.EqualTo(sold == "true"));
        var lines = csv.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.That(lines.Skip(1).Select(l => l.Split(',')[0]), Is.EqualTo(ids.Split(',').Select(id => Uuid(long.Parse(id)))));
        var includesUnsold = sold is "false" or "all";
        Assert.That(lines[0].Split(',').Count(c => c == "sold"), Is.EqualTo(includesUnsold ? 1 : 0));
        if (includesUnsold)
        {
            Assert.That(lines[0].Split(',').Count(c => c == "startingBid"), Is.EqualTo(1));
            Assert.That(lines.Skip(1).Select(l => l.Split(',').Last()), Is.EqualTo(ids.Split(',').Select(id => (id is "4" or "2").ToString())));
        }
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task RowsOfAMonthWithoutMergedScyllaRowsComeFromScyllaOrFailExplicitly(bool write, bool read)
    {
        var archive = ExportArchive(ArchiveOf(Row(1, SepStart.AddDays(3))), scyllaMerged: false);
        var scylla = new FakeScylla(write, read) { Rows = { Row(3, SepStart.AddDays(1)) } };
        var mariaDb = new FakeMariaDb();
        var query = new FakeQuery(scylla, mariaDb, archive);
        var source = new ExportRowSource(archive, mariaDb, query.ScyllaExportSource);

        if (read)
        {
            Assert.That((await ToList(source.ReadEndedAsync(Tag, SepStart, SepStart.AddDays(9)))).Select(r => r.Uuid), Is.EqualTo(new[] { Uuid(1), Uuid(3) }));
            return;
        }
        var error = Assert.ThrowsAsync<CoflnetException>(() => ToList(source.ReadEndedAsync(Tag, SepStart, SepStart.AddDays(9))));
        Assert.That(error.Slug, Is.EqualTo("archive_incomplete"));
        Assert.That(ExportService.UserFacingError(error), Does.Contain("2020-09"), "the message of the failed export job");
    }

    [Test]
    public void LimitedQueryRejectsIncompleteMonthBeforeReturningArchiveRows()
    {
        var archive = ExportArchive(ArchiveOf(Row(1, SepStart.AddDays(3))), scyllaMerged: false);
        var mariaDb = new FakeMariaDb();
        var query = new FakeQuery(new FakeScylla(false, false), mariaDb, archive);

        var error = Assert.ThrowsAsync<CoflnetException>(() => ToList(query.GetFiltered(Tag, null, SepStart, SepStart.AddDays(9), 1)));
        Assert.That(error.Slug, Is.EqualTo("archive_incomplete"));
    }

    // ---------------------------------------------------------------- SkyApi: GET /api/archive/v2/player/{id}/sells

    [TestCaseSource(nameof(Combinations))]
    public void ArchivedPlayerSellsAreServedWithoutScylla(bool write, bool read)
    {
        // the answers themselves are covered by ArchiveV2ControllerTests, they do not depend on the settings
        var services = ConfiguredServices(write, read);
        services.AddSingleton<ISession>(_ => throw new InvalidOperationException("Scylla is gone"));
        using var provider = services.BuildServiceProvider();

        var controller = ActivatorUtilities.CreateInstance<ArchiveV2Controller>(provider);

        Assert.That(FieldOf(controller, "service"), Is.InstanceOf<ArchiveReadService>());
        Assert.Throws<InvalidOperationException>(() => provider.GetRequiredService<ScyllaService>());
    }

    // ---------------------------------------------------------------- endpoints without a known caller

    [TestCaseSource(nameof(Combinations))]
    public async Task PriceSumaryUsesRecentSalesOfTheStoreThatHasThem(bool write, bool read)
    {
        var now = DateTime.UtcNow;
        var mariaDb = new FakeMariaDb { Rows = { Row(1, now.AddHours(-1), 100), Row(2, now.AddHours(-30), 300), Row(3, now.AddDays(-3), 9000), Row(4, now.AddDays(1), 9000) } };
        var scylla = new FakeScylla(write, read, mariaDb) { Rows = { Row(5, now.AddHours(-2), 700) } };
        var controller = new PricesController(scylla, null);

        var sumary = await controller.GetSumary(Tag, new Dictionary<string, string>());
        var lastDay = await controller.GetSumary(Tag, new Dictionary<string, string> { ["days"] = "1", ["HighestBid"] = ">50" });

        var fromScylla = write && read;
        Assert.That((sumary.Volume, sumary.Min, sumary.Max, sumary.Mean), Is.EqualTo(fromScylla ? (1, 700L, 700L, 700d) : (2, 100L, 300L, 200d)));
        Assert.That(lastDay.Max, Is.EqualTo(fromScylla ? 700 : 100));
        Assert.That(scylla.Reads, Is.EqualTo(fromScylla ? new[] { "sold", "sold" } : Array.Empty<string>()));
        Assert.That(mariaDb.Reads, Is.EqualTo(fromScylla ? 0 : 2));
    }

    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(false, false)]
    public async Task RecentOverviewAndPriceHistoryReadMariaDbAndTheArchiveWithoutWrites(bool write, bool read)
    {
        var now = DateTime.UtcNow;
        var recent = Row(1, DateTime.SpecifyKind(now.AddMinutes(-5), DateTimeKind.Unspecified), 100); // like a MariaDB row
        var mariaDb = new FakeMariaDb { Rows = { recent, Row(2, now.AddDays(-3), 300), Row(3, now.AddDays(-20), 300) } };
        var scylla = new FakeScylla(write, read, mariaDb);
        var names = new Mock<IPlayerNameApi>();
        var query = new FakeQuery(scylla, mariaDb, ExportArchive(ArchiveOf(Row(4, SepStart.AddDays(3)), Row(5, SepStart.AddDays(6))), scyllaMerged: true), names.Object);

        var overview = (await query.GetRecentOverview(Tag, new Dictionary<string, string>())).ToList();
        var archivedDay = await ToList(query.GetFiltered(Tag, new Dictionary<string, string>(), SepStart.AddDays(2), SepStart.AddDays(3)));
        var one = await ToList(query.GetFiltered(Tag, new Dictionary<string, string> { ["HighestBid"] = ">200" }, now.AddDays(-30), now, 1));

        Assert.That(overview.Select(a => a.Uuid), Is.EqualTo(new[] { Uuid(1), Uuid(2) }), "newest first, last two weeks");
        Assert.That(overview.Select(a => a.End.Kind), Is.All.EqualTo(DateTimeKind.Utc));
        Assert.That(archivedDay.Select(a => a.Uuid), Is.EqualTo(new[] { Uuid(4) }));
        Assert.That(one.Select(a => a.Uuid), Is.EqualTo(new[] { Uuid(2) }));
        Assert.That(scylla.Reads, Is.Empty);
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task PlayerAuctionsStartWithMariaDbWithoutWritesAndContinueWithWhatScyllaStillHas(bool write, bool read)
    {
        var end = SepStart.AddDays(10);
        var mariaDb = new FakeMariaDb { Rows = { Row(1, SepStart.AddDays(9)), Row(2, SepStart.AddDays(8), 800) } };
        // an outdated version of an auction MariaDB has, an older one only Scylla has, and one that ends later
        var scylla = new FakeScylla(write, read, mariaDb) { Rows = { Row(2, SepStart.AddDays(8), 1), Row(3, SepStart.AddDays(2)), Row(6, SepStart.AddDays(20)) } };
        var controller = new AuctionController(scylla, null, null);

        var auctions = (await controller.GetPlayerAuctions(Player.ToString("N"), end)).ToList();
        var newest = (await controller.GetPlayerAuctions(Player.ToString("N"), end, 1)).ToList();

        if (write && read)
        {
            Assert.That(auctions, Is.EqualTo(scylla.Rows));
            Assert.That(mariaDb.Reads, Is.Zero);
            return;
        }
        Assert.That(auctions.Select(a => a.Uuid), Is.EqualTo(read ? new[] { Uuid(1), Uuid(2), Uuid(3) } : new[] { Uuid(1), Uuid(2) }));
        Assert.That(auctions[1].HighestBidAmount, Is.EqualTo(800));
        Assert.That(newest.Select(a => a.Uuid), Is.EqualTo(new[] { Uuid(1) }));
        Assert.That(scylla.Reads, Is.EqualTo(read ? new[] { "player" } : Array.Empty<string>()));
    }

    [TestCase(false, true)]
    [TestCase(false, false)]
    public async Task PlayerHistoryKeepsItsRecentAuctionsWithoutWrites(bool write, bool read)
    {
        var mariaDb = new FakeMariaDb { Rows = { Row(1, DateTime.UtcNow.AddDays(-1)) } };
        var controller = new PlayerArchiveController(new FakeScylla(write, read, mariaDb), new ConfigurationBuilder().Build(), NullLogger<PlayerArchiveController>.Instance);

        var history = (PlayerAuctionHistory)((OkObjectResult)(await controller.GetPlayerHistory(Player.ToString("N"))).Result).Value;

        Assert.That(history.RecentAuctions.Select(a => a.Uuid), Is.EqualTo(new[] { Uuid(1) }));
        Assert.That(history.ScyllaDbCount, Is.EqualTo(1));
    }

    // ---------------------------------------------------------------- MariaDB query

    [TestCase(true, 1)]
    [TestCase(false, 2)]
    [TestCase(null, 1, 2)]
    public void EndedQueryUsesTheIndexersItemId(bool? sold, params int[] expected)
    {
        const string tag = "CROWN_OF_AVARICE";
        var items = new ItemDetails(null);
        items.TagLookup[tag] = 123;
        var start = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        var rows = new[]
        {
            new SaveAuction { Id = 1, ItemId = 123, Tag = tag, End = start.AddDays(1), HighestBidAmount = 500 },
            new SaveAuction { Id = 2, ItemId = 123, Tag = tag, End = start.AddDays(2) },
            new SaveAuction { Id = 3, ItemId = 456, Tag = tag, End = start.AddDays(3), HighestBidAmount = 500 },
            new SaveAuction { Id = 4, ItemId = 123, Tag = "OTHER", End = start.AddDays(4), HighestBidAmount = 500 }
        };

        var result = MariaDbExportLive.EndedQuery(rows.AsQueryable(), items, tag, start, start.AddMonths(1), sold);
        Assert.That(result.Select(a => a.Id), Is.EqualTo(expected));
    }

    [Test]
    public void PlayerQueryFiltersBySellerAndLimitsByEndTime()
    {
        var options = new DbContextOptionsBuilder<HypixelContext>().UseMySql("Server=synthetic-only", new MariaDbServerVersion("10.11.6")).Options;
        using var db = new HypixelContext(options);

        Assert.That(db.Model.FindEntityType(typeof(SaveAuction)).GetIndexes().Any(i => i.Properties[0].Name == nameof(SaveAuction.SellerId)), Is.True);
        var sql = MariaDbExportLive.PlayerQuery(db.Auctions, 5, DateTime.UtcNow, 50_000).ToQueryString();
        Assert.That(sql, Does.Contain("`SellerId` =").And.Contain("ORDER BY `a`.`End` DESC, `a`.`Id` DESC").And.Contain("LIMIT 1000"));
    }

    [Test]
    public void PlayerAuctionsEndBeforeTheRequestedTime()
    {
        var before = SepStart.AddDays(5);
        var rows = new[] { Row(1, before.AddTicks(-1)), Row(2, before.AddDays(-2)), Row(3, before), Row(4, before.AddDays(1)), Row(5, before.AddDays(-1)) };
        for (var i = 0; i < rows.Length; i++)
            (rows[i].Id, rows[i].SellerId) = (i + 1, i == 4 ? 6 : 5);

        Assert.That(MariaDbExportLive.PlayerQuery(rows.AsQueryable(), 5, before, 10).Select(a => a.Id), Is.EqualTo(new[] { 1, 2 }));
        Assert.That(MariaDbExportLive.PlayerQuery(rows.AsQueryable(), 5, before, 1).Select(a => a.Id), Is.EqualTo(new[] { 1 }));
    }

    [Test]
    public void PlayerAuctionsFromMariaDbAreMaskedAndSerializedAsUtcNewestFirst()
    {
        static DateTime AsLoaded(DateTime time) => DateTime.SpecifyKind(time, DateTimeKind.Unspecified);
        var older = Row(1, AsLoaded(SepStart));
        older.Bids[0].Bidder = PlayerOptOut.LegacyPlayerUuids[0];
        var newer = Row(2, AsLoaded(SepStart.AddDays(1)));
        newer.ItemCreatedAt = AsLoaded(newer.ItemCreatedAt);

        var rows = MariaDbExportLive.ToPlayerRows(new[] { older, newer });

        Assert.That(rows.Select(r => r.Uuid), Is.EqualTo(new[] { Uuid(2), Uuid(1) }));
        Assert.That(rows.SelectMany(r => new[] { r.Start, r.End, r.ItemCreatedAt, r.Bids[0].Timestamp }).Select(t => t.Kind), Is.All.EqualTo(DateTimeKind.Utc));
        Assert.That((rows[0].End, rows[0].Bids[0].Timestamp), Is.EqualTo((SepStart.AddDays(1), SepStart.AddDays(1).AddHours(-1))), "marked, not converted");
        Assert.That(JsonConvert.SerializeObject(rows[0]), Does.Contain("2020-09-02T00:00:00Z"));
        Assert.That(PlayerOptOut.IsAnonymousUuid(rows[1].Bids[0].Bidder), Is.True);
    }

    [Test]
    public async Task AuctionsOfAnOptedOutPlayerAreNotReadFromMariaDb()
    {
        var mariaDb = new MariaDbExportLive(new Mock<IServiceScopeFactory>(MockBehavior.Strict).Object);
        Assert.That(await mariaDb.ReadPlayerAsync(Guid.Parse(PlayerOptOut.LegacyPlayerUuids[0]), DateTime.UtcNow, 10), Is.Empty);
        Assert.That(await mariaDb.ReadPlayerAsync(Player, DateTime.UtcNow, 0), Is.Empty);
    }
}
