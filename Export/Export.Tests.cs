using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Auctions.Archive;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;
using RestSharp;
using static Coflnet.Sky.Auctions.Services.ExportService;

namespace Coflnet.Sky.Auctions.Services;

public class ExportRetentionTests
{
    private static readonly Guid Job = Guid.Parse("0123456789abcdef0123456789abcdef");

    [Test]
    public void KeyHasTheDayAndJobButNoEmail()
    {
        Assert.That(ExportRetention.Key(Job, new DateTime(2026, 12, 9, 23, 0, 0, DateTimeKind.Utc)),
            Is.EqualTo("exports/2026-12-09/0123456789abcdef0123456789abcdef.csv"));
    }

    [Test]
    public void LinkIsSignedForTheTimeLeftAndNeverLongerThanSevenDays()
    {
        var done = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
        Assert.That(ExportRetention.RemainingAt(done, done), Is.EqualTo(TimeSpan.FromDays(7)));
        Assert.That(ExportRetention.RemainingAt(done, done.AddDays(6)), Is.EqualTo(TimeSpan.FromDays(1)));
        Assert.That(ExportRetention.RemainingAt(done, done.AddDays(7)), Is.Null);
        // a clock behind the completion time must not ask for more than SigV4 allows
        Assert.That(ExportRetention.RemainingAt(done, done.AddHours(-3)), Is.EqualTo(TimeSpan.FromDays(7)));
    }

    [Test]
    public void FilesAreDeletedNineDaysAfterTheirKeyDayInBothKeyLayouts()
    {
        var now = new DateTime(2026, 12, 20, 0, 0, 0, DateTimeKind.Utc);
        Assert.That(ExportRetention.IsDeletable("exports/2026-12-10/x.csv", now), Is.True);
        Assert.That(ExportRetention.IsDeletable("exports/2026-12-11/x.csv", now), Is.False);
        Assert.That(ExportRetention.IsDeletable("exports/someone@example.com/2026-11-01/x.csv", now), Is.True);
        Assert.That(ExportRetention.IsDeletable("exports/no-date/x.csv", now), Is.False);
        Assert.That(ExportRetention.IsDeletable("auctions/v2/2020-01-01/x", now), Is.False);
    }

    [Test]
    public void FileNameKeepsOnlySafeCharacters()
    {
        var start = new DateTime(2019, 7, 1, 0, 0, 0, DateTimeKind.Utc);
        var end = new DateTime(2026, 12, 9, 0, 0, 0, DateTimeKind.Utc);
        Assert.That(ExportRetention.FileName("PET_ENDER_DRAGON", start, end), Is.EqualTo("PET_ENDER_DRAGON_2019-07-01_2026-12-09.csv"));
        Assert.That(ExportRetention.FileName("a\"b;\r\nc/..", start, end), Is.EqualTo("abc_2019-07-01_2026-12-09.csv"));
        Assert.That(ExportRetention.FileName("\"", start, end), Does.StartWith("export_"));
    }
}

public class ExportRowSourceTests
{
    private const string Tag = "HYPERION";

    private class FakeArchive : IExportArchive
    {
        public Dictionary<int, bool> Months = new();
        public List<(int Month, DateTime From, DateTime To)> Reads = new();
        public Exception FailOn;

        public Task<IReadOnlyDictionary<int, bool>> ArchivedMonthsAsync(string tag, CancellationToken ct) => Task.FromResult<IReadOnlyDictionary<int, bool>>(Months);

        public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, int month, DateTime from, DateTime to, bool? sold, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            Reads.Add((month, from, to));
            if (FailOn != null)
                throw FailOn;
            yield return new SaveAuction { Uuid = "archive-" + month, End = to.AddSeconds(-1) };
        }
    }

    private class FakeLive : IExportLive
    {
        public List<(DateTime From, DateTime To)> Reads = new();
        /// <summary>Also returns a row with the uuid the fake archive has for the month (written with dashes and upper case).</summary>
        public bool AlsoArchivedRow;

        public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime from, DateTime to, bool? sold, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            Reads.Add((from, to));
            var month = ArchiveMonths.MonthOf(from);
            if (AlsoArchivedRow)
                yield return new SaveAuction { Uuid = "ARCHIVE-" + month, End = to.AddSeconds(-2) };
            yield return new SaveAuction { Uuid = "live-" + month, End = to.AddSeconds(-1) };
        }
    }

    private static DateTime Utc(int y, int m, int d) => new(y, m, d, 0, 0, 0, DateTimeKind.Utc);

    private static async Task<List<string>> Read(ExportRowSource source, DateTime start, DateTime end, CancellationToken ct = default, bool? sold = true)
    {
        var result = new List<string>();
        await foreach (var row in source.ReadEndedAsync(Tag, start, end, sold, ct))
            result.Add(row.Uuid);
        return result;
    }

    [TestCase(1)]
    [TestCase(14)]
    public async Task OpenMonthsSkipTheArchiveIndex(int januaryDay)
    {
        var now = Utc(2027, 1, januaryDay).AddHours(12);
        var archive = new Moq.Mock<IExportArchive>(Moq.MockBehavior.Strict);
        var source = new ExportRowSource(archive.Object, new FakeLive(), null) { UtcNow = () => now };

        Assert.That(await Read(source, Utc(2026, 12, 1), now), Is.EqualTo(new[] { "live-202701", "live-202612" }));
    }

    [TestCase(-1, true, "live-202612")]
    [TestCase(0, false, "live-202612")]
    [TestCase(0, true, "archive-202612")]
    public async Task MixedRangeUsesArchiveOnlyOnceClosedAndPublished(int ticksFromClose, bool published, string december)
    {
        var now = Utc(2027, 1, 15).AddTicks(ticksFromClose);
        var archive = new FakeArchive { Months = { [202611] = true, [202701] = true } };
        if (published)
            archive.Months[202612] = true;
        var source = new ExportRowSource(archive, new FakeLive(), null) { UtcNow = () => now };

        Assert.That(await Read(source, Utc(2026, 11, 1), now),
            Is.EqualTo(new[] { "live-202701", december, "archive-202611" }));
    }

    [Test]
    public async Task ArchivedMonthsComeFromTheArchiveAndTheRestFromMariaDbNewestFirst()
    {
        var archive = new FakeArchive { Months = { [202609] = true, [202610] = true } };
        var live = new FakeLive();
        var scylla = new FakeLive();
        var source = new ExportRowSource(archive, live, scylla);
        var sources = new List<ExportRowSource.MonthSource>();
        source.OnMonth = (_, store) => sources.Add(store);
        var rows = await Read(source, Utc(2026, 9, 15), Utc(2026, 12, 9));

        Assert.That(rows, Is.EqualTo(new[] { "live-202612", "live-202611", "archive-202610", "archive-202609" }));
        // (start, end] like the old EndAfter/EndBefore filters: read as [start + 1 tick, end + 1 tick)
        Assert.That(archive.Reads[1], Is.EqualTo((202609, Utc(2026, 9, 15).AddTicks(1), Utc(2026, 10, 1))));
        Assert.That(live.Reads[0], Is.EqualTo((Utc(2026, 12, 1), Utc(2026, 12, 9).AddTicks(1))));
        Assert.That(scylla.Reads, Is.Empty);
        Assert.That(sources.Take(2), Is.EqualTo(Enumerable.Repeat(ExportRowSource.MonthSource.MariaDb, 2)));
    }

    [Test]
    public async Task SevenYearsStartAtTheFirstMonthWithDataAndAnEndOnAMonthStartReadsOnlyThatInstant()
    {
        var archive = new FakeArchive();
        for (var m = 201901; m <= 202610; m = ArchiveMonths.Next(m))
            archive.Months[m] = true;
        var live = new FakeLive();
        var rows = await Read(new ExportRowSource(archive, live, new FakeLive()), Utc(2010, 1, 1), Utc(2026, 11, 1));

        Assert.That(live.Reads, Is.EqualTo(new[] { (Utc(2026, 11, 1), Utc(2026, 11, 1).AddTicks(1)) }), "the end is inclusive");
        Assert.That(rows.Count, Is.EqualTo(8 * 12 - 2 + 1));
        Assert.That(rows[1], Is.EqualTo("archive-202610"));
        Assert.That(rows.Last(), Is.EqualTo("archive-201901"));
        Assert.That(archive.Reads.Last().From, Is.EqualTo(Utc(2019, 1, 1)));
    }

    [Test]
    public async Task ArchivedMonthsWithoutMergedScyllaRowsGetTheScyllaRowsTheArchiveLacks()
    {
        var archive = new FakeArchive { Months = { [202402] = false, [202401] = true } };
        var live = new FakeLive();
        var scylla = new FakeLive { AlsoArchivedRow = true };
        var source = new ExportRowSource(archive, live, scylla);
        var sources = new List<ExportRowSource.MonthSource>();
        source.OnMonth = (_, s) => sources.Add(s);

        var rows = await Read(source, Utc(2024, 1, 10), Utc(2024, 2, 20));

        Assert.That(rows, Is.EqualTo(new[] { "archive-202402", "live-202402", "archive-202401" }));
        Assert.That(sources, Is.EqualTo(new[] { ExportRowSource.MonthSource.ArchiveAndScylla, ExportRowSource.MonthSource.Archive }));
        Assert.That(scylla.Reads, Has.Count.EqualTo(1));
        Assert.That(live.Reads, Is.Empty);
    }

    [TestCase(false)]
    [TestCase(null)]
    public void ExportsIncludingUnsoldRejectUnmergedSnapshots(bool? sold)
    {
        var archive = new FakeArchive { Months = { [202402] = false } };
        var scylla = new FakeLive { AlsoArchivedRow = true };
        var source = new ExportRowSource(archive, new FakeLive(), scylla);
        var error = Assert.ThrowsAsync<CoflnetException>(() => Read(source, Utc(2024, 2, 1), Utc(2024, 2, 20), sold: sold));
        Assert.That(error.Slug, Is.EqualTo("archive_incomplete"));
        Assert.That(scylla.Reads, Is.Empty);
    }

    [Test]
    public async Task WithoutArchiveEveryMonthIsReadFromMariaDb()
    {
        var live = new FakeLive();
        var scylla = new FakeLive();
        var rows = await Read(new ExportRowSource(null, live, scylla), Utc(2026, 10, 20), Utc(2026, 11, 2));
        Assert.That(rows, Is.EqualTo(new[] { "live-202611", "live-202610" }));
        Assert.That(scylla.Reads, Is.Empty);
    }

    [Test]
    public void AFailingArchiveMonthFailsTheExport()
    {
        var archive = new FakeArchive { Months = { [202010] = true }, FailOn = new InvalidDataException("missing part") };
        var source = new ExportRowSource(archive, new FakeLive(), new FakeLive());
        Assert.ThrowsAsync<InvalidDataException>(() => Read(source, Utc(2020, 10, 1), Utc(2020, 11, 1)));
    }

    [Test]
    public async Task EmptyAndReversedRangesReadNothing()
    {
        var live = new FakeLive();
        var source = new ExportRowSource(null, live, new FakeLive());
        Assert.That(await Read(source, Utc(2026, 1, 1), Utc(2026, 1, 1)), Is.Empty);
        Assert.That(await Read(source, Utc(2026, 2, 1), Utc(2026, 1, 1)), Is.Empty);
        Assert.That(await Read(source, Utc(2015, 1, 1), Utc(2018, 1, 1)), Is.Empty);
        Assert.That(live.Reads, Is.Empty);
    }

    [Test]
    public void CancellationStopsBetweenMonths()
    {
        using var cts = new CancellationTokenSource();
        var source = new ExportRowSource(null, new FakeLive(), new FakeLive()) { OnMonth = (_, _) => cts.Cancel() };
        Assert.CatchAsync<OperationCanceledException>(() => Read(source, Utc(2026, 1, 1), Utc(2026, 6, 1), cts.Token));
    }
}

public class MariaDbExportLiveTests
{
    [Test]
    public void RunningAuctionsThatEndAfterNowAreNotRead()
    {
        var now = new DateTime(2026, 12, 10, 12, 0, 0, DateTimeKind.Utc);
        var bounds = MariaDbExportLive.ReadBounds(now.AddDays(-1), now.AddDays(5), now);
        Assert.That(bounds.Value.Upper, Is.LessThan(now));
        Assert.That(bounds.Value.Upper, Is.GreaterThan(now.AddMilliseconds(-1)));
        Assert.That(MariaDbExportLive.ReadBounds(now.AddDays(1), now.AddDays(2), now), Is.Null);
    }

    [Test]
    public void BoundsKeepMicrosecondsAndTheExclusiveEnd()
    {
        var now = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var from = new DateTime(2026, 11, 1, 0, 0, 0, DateTimeKind.Utc).AddTicks(1);
        var to = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        var (lower, upper) = MariaDbExportLive.ReadBounds(from, to, now).Value;
        Assert.That(lower, Is.EqualTo(from.AddTicks(9)));
        Assert.That(upper, Is.EqualTo(to.AddTicks(-10)));
    }

    [Test]
    public void ExportRowFlattensItemBytesAndMasksIdentitiesWhileKeepingDetails()
    {
        var optedOut = PlayerOptOut.LegacyPlayerUuids[0];
        const string otherPlayer = "b42824ec3ded47ea835a75fffad602cb";
        var bytes = new fNbt.NbtFile(new fNbt.Tags.NbtCompound("") { new fNbt.Tags.NbtString("uid", "abcdef123456") })
            .SaveToBuffer(fNbt.NbtCompression.None);
        var row = new SaveAuction
        {
            AuctioneerId = optedOut,
            ProfileId = optedOut,
            Coop = new List<string> { optedOut, otherPlayer },
            Bids = new List<SaveBids> { new() { Bidder = optedOut, Amount = 500 }, new() { Bidder = otherPlayer, Amount = 100 } },
            Enchantments = new List<Enchantment> { new() { Level = 3 } },
            NbtData = new NbtData { data = bytes },
        };

        var result = MariaDbExportLive.ToExportRow(row);

        Assert.That(PlayerOptOut.IsAnonymousUuid(result.AuctioneerId), Is.True);
        Assert.That(result.ProfileId, Is.Null);
        Assert.That(PlayerOptOut.IsAnonymousUuid(result.Bids[0].Bidder), Is.True);
        Assert.That(result.Bids.Select(b => b.Amount), Is.EqualTo(new[] { 500L, 100L }));
        Assert.That(result.Bids[1].Bidder, Is.EqualTo(otherPlayer));
        Assert.That(result.Coop, Is.EqualTo(new[] { otherPlayer }));
        Assert.That(result.Enchantments.Single().Level, Is.EqualTo(3));
        Assert.That(result.NbtData.data, Is.EqualTo(bytes));
        Assert.That(ExportCsvWriter.ItemUid(result), Is.EqualTo("abcdef123456"));
    }
}

public class ReaderExportArchiveTests
{
    private const string Tag = "HYPERION";
    private const int Sep = 202009;
    private static readonly DateTime SepStart = new(2020, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    private static string Uuid(long uid) => uid.ToString("x16").PadRight(32, '0');

    private static SaveAuction Row(long uid, int day, long highestBid) => new()
    {
        Uuid = Uuid(uid),
        UId = AuctionService.Instance.GetId(Uuid(uid)),
        Tag = Tag,
        ItemName = "Hyperion",
        End = SepStart.AddDays(day),
        Start = SepStart.AddDays(day - 1),
        AuctioneerId = Uuid(9000),
        StartingBid = 100,
        HighestBidAmount = highestBid,
        Count = 1,
        Tier = Tier.LEGENDARY,
        Category = Category.WEAPON,
        ItemCreatedAt = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        NbtData = new NbtData { data = new byte[] { 1, 2, 3 } },
        Bids = highestBid > 0 ? new List<SaveBids> { new() { Bidder = Uuid(5000), Amount = highestBid, Timestamp = SepStart.AddDays(day - 1).AddHours(1) } } : new List<SaveBids>(),
        Enchantments = new List<Enchantment>(),
        NBTLookup = new List<NBTLookup>(),
    };

    [Test]
    public async Task ReadsOnlySoldAuctionsOfTheRangeNewestFirst()
    {
        PlayerOptOut.ResetMemory();
        var store = new InMemoryAuctionBlobStore();
        var lookup = new InMemoryLocationLookup();
        var rows = new[] { Row(1, 2, 500), Row(2, 5, 0), Row(3, 10, 700), Row(4, 20, 900), Row(5, 25, 300) };
        var block = ArchivedAuctionBlock.FromAuctions(Tag, Sep, 0, ArchivedAuctionBlock.SourceMariaDb, rows);
        await store.WriteBlockAsync(block);
        await store.WriteIndexAsync(new ArchivedTagIndex { Tag = Tag }.Upsert(new ArchivedMonthEntry
        {
            Month = Sep, Parts = 1, Rows = rows.Length, SoldRows = 4, PartSha256 = new List<string> { block.Sha256() },
            Source = ArchivedAuctionBlock.SourceMariaDb, VerifiedAt = SepStart.AddMonths(2),
        }));
        var archive = new ReaderExportArchive(new ArchivedAuctionReader(store, lookup, NullLogger.Instance), null, _ => Task.FromResult(new HashSet<int> { Sep }));

        Assert.That(await archive.ArchivedMonthsAsync(Tag, default), Is.EqualTo(new Dictionary<int, bool> { [Sep] = true }));
        var read = new List<SaveAuction>();
        await foreach (var a in archive.ReadEndedAsync(Tag, Sep, SepStart.AddDays(2), SepStart.AddDays(20), true, default))
            read.Add(a);
        // day 20 is the exclusive end, day 5 is unsold
        Assert.That(read.Select(a => a.HighestBidAmount), Is.EqualTo(new[] { 700L, 500L }));
        Assert.That(read.All(a => a.FlatenedNBT != null && a.FlatenedNBT.Count == 0), Is.True, "unparsable item bytes: an empty map");
        read[0].FlatenedNBT["mutated"] = "x";
        Assert.That(read[1].FlatenedNBT, Is.Empty, "rows without nbt do not share one map");
    }

    [Test]
    public async Task ArchivedMariaDbRowsAreFilterableByTheirItemBytes()
    {
        PlayerOptOut.ResetMemory();
        var store = new InMemoryAuctionBlobStore();
        var bytes = new fNbt.NbtFile(new fNbt.Tags.NbtCompound("") { new fNbt.Tags.NbtString("uid", "abcdef123456"), new fNbt.Tags.NbtInt("rarity_upgrades", 1) })
            .SaveToBuffer(fNbt.NbtCompression.None);
        var row = Row(1, 3, 500);
        row.NbtData = new NbtData { data = bytes };
        var block = ArchivedAuctionBlock.FromAuctions(Tag, Sep, 0, ArchivedAuctionBlock.SourceMariaDb, new[] { row });
        await store.WriteBlockAsync(block);
        await store.WriteIndexAsync(new ArchivedTagIndex { Tag = Tag }.Upsert(new ArchivedMonthEntry
        {
            Month = Sep, Parts = 1, Rows = 1, SoldRows = 1, PartSha256 = new List<string> { block.Sha256() },
            Source = ArchivedAuctionBlock.SourceMariaDb, VerifiedAt = SepStart.AddMonths(2),
        }));
        var archive = new ReaderExportArchive(new ArchivedAuctionReader(store, new InMemoryLocationLookup(), NullLogger.Instance), null, _ => Task.FromResult(new HashSet<int>()));

        Assert.That(await archive.ArchivedMonthsAsync(Tag, default), Is.EqualTo(new Dictionary<int, bool> { [Sep] = false }), "MariaDB parts without scylla_at are not complete");
        var read = new List<SaveAuction>();
        await foreach (var a in archive.ReadEndedAsync(Tag, Sep, SepStart, SepStart.AddMonths(1), true, default))
            read.Add(a);
        Assert.That(read.Single().FlatenedNBT["rarity_upgrades"], Is.EqualTo("1"));
        Assert.That(ExportCsvWriter.ItemUid(read.Single()), Is.EqualTo("abcdef123456"));
    }

    [TestCase("scylla", false, true)]
    [TestCase("merged", false, true)]
    [TestCase("mariadb", true, true)]
    [TestCase("mariadb", false, false)]
    public async Task AMonthIsCompleteOnceItsScyllaRowsAreMerged(string source, bool scyllaAt, bool complete)
    {
        var store = new InMemoryAuctionBlobStore();
        await store.WriteIndexAsync(new ArchivedTagIndex { Tag = Tag }.Upsert(new ArchivedMonthEntry
        {
            Month = Sep, Parts = 1, Rows = 1, SoldRows = 1, PartSha256 = new List<string> { "x" }, Source = source, VerifiedAt = SepStart,
        }));
        var merged = scyllaAt ? new HashSet<int> { Sep } : new HashSet<int>();
        var archive = new ReaderExportArchive(new ArchivedAuctionReader(store, new InMemoryLocationLookup(), NullLogger.Instance), null, _ => Task.FromResult(merged));
        Assert.That((await archive.ArchivedMonthsAsync(Tag, default))[Sep], Is.EqualTo(complete));
    }

    [TestCase(202103, false)]
    [TestCase(202104, true)]
    [TestCase(201906, true)]
    public async Task OnlyMonthsOfTheSweepRangeWaitForTheirScyllaRows(int month, bool complete)
    {
        var store = new InMemoryAuctionBlobStore();
        await store.WriteIndexAsync(new ArchivedTagIndex { Tag = Tag }.Upsert(new ArchivedMonthEntry
        {
            Month = month, Parts = 1, Rows = 1, SoldRows = 1, PartSha256 = new List<string> { "x" }, Source = "mariadb", VerifiedAt = SepStart,
        }));
        var lookups = 0;
        var sweep = new ScyllaArchiveOptions { OldestMonth = 201907, NewestMonth = 202103 };
        var archive = new ReaderExportArchive(new ArchivedAuctionReader(store, new InMemoryLocationLookup(), NullLogger.Instance), sweep,
            _ => { lookups++; return Task.FromResult(new HashSet<int>()); });
        Assert.That((await archive.ArchivedMonthsAsync(Tag, default))[month], Is.EqualTo(complete));
        Assert.That(lookups, Is.EqualTo(complete ? 0 : 1), "MariaDB is only asked when a month may still lack Scylla rows");
    }

    [Test]
    public void ScyllaNbtLookupBecomesTheFlattenedNbtFiltersRead()
    {
        var auction = new ArchivedAuction
        {
            Row = new SaveAuction { Uuid = Uuid(1), NbtData = new NbtData { data = new byte[] { 1 } } },
            Extras = new ScyllaAuctionExtras { NbtLookupStrings = new Dictionary<string, string> { ["uid"] = "abcdef123456", ["rarity_upgrades"] = "1" } },
        };
        var row = ReaderExportArchive.ToFilterable(auction);
        Assert.That(row.FlatenedNBT["uid"], Is.EqualTo("abcdef123456"));
        Assert.That(ExportCsvWriter.ItemUid(row), Is.EqualTo("abcdef123456"));
    }
}

public class MultipartUploadStreamTests
{
    private const int Part = MultipartUploadStream.MinPartSize;

    private class FakeTarget : IExportBlobTarget
    {
        public readonly List<string> Calls = new();
        public readonly List<int> PartLengths = new();
        public byte[] Put;
        public int FailPart = -1;
        public bool FailAbort;
        public string ContentDisposition;

        public Task<string> StartMultipartAsync(string key, string contentType, string contentDisposition, CancellationToken ct)
        {
            Calls.Add("start");
            ContentDisposition = contentDisposition;
            return Task.FromResult("upload-1");
        }

        public Task<string> UploadPartAsync(string key, string uploadId, int partNumber, byte[] data, int length, CancellationToken ct)
        {
            Calls.Add("part" + partNumber);
            if (partNumber == FailPart)
                throw new IOException("part failed");
            PartLengths.Add(length);
            return Task.FromResult("etag" + partNumber);
        }

        public Task CompleteMultipartAsync(string key, string uploadId, IReadOnlyList<KeyValuePair<int, string>> parts, CancellationToken ct)
        {
            Calls.Add("complete:" + string.Join(",", parts.Select(p => p.Key + "=" + p.Value)));
            return Task.CompletedTask;
        }

        public Task AbortMultipartAsync(string key, string uploadId, CancellationToken ct)
        {
            Calls.Add("abort");
            if (FailAbort)
                throw new IOException("abort failed");
            return Task.CompletedTask;
        }

        public Task PutAsync(string key, byte[] data, int length, string contentType, string contentDisposition, CancellationToken ct)
        {
            Calls.Add("put");
            Put = data.Take(length).ToArray();
            ContentDisposition = contentDisposition;
            return Task.CompletedTask;
        }
    }

    [Test]
    public async Task SmallOutputIsOnePut()
    {
        var target = new FakeTarget();
        await using (var stream = new MultipartUploadStream(target, "k", "text/csv", "attachment", Part, default))
        {
            await stream.WriteAsync(Encoding.UTF8.GetBytes("a,b\n"));
            await stream.CompleteAsync();
        }
        Assert.That(target.Calls, Is.EqualTo(new[] { "put" }));
        Assert.That(Encoding.UTF8.GetString(target.Put), Is.EqualTo("a,b\n"));
        Assert.That(target.ContentDisposition, Is.EqualTo("attachment"));
    }

    [Test]
    public async Task EveryPartButTheLastHasExactlyThePartSize()
    {
        var target = new FakeTarget();
        var chunk = new byte[Part / 3 + 7];
        long total = 0;
        await using (var stream = new MultipartUploadStream(target, "k", "text/csv", null, Part, default))
        {
            for (var i = 0; i < 8; i++)
            {
                await stream.WriteAsync(chunk);
                total += chunk.Length;
            }
            await stream.CompleteAsync();
            Assert.That(stream.BytesWritten, Is.EqualTo(total));
        }
        Assert.That(target.PartLengths.Take(target.PartLengths.Count - 1), Is.All.EqualTo(Part));
        Assert.That(target.PartLengths.Sum(l => (long)l), Is.EqualTo(total));
        Assert.That(target.Calls.First(), Is.EqualTo("start"));
        Assert.That(target.Calls.Last(), Is.EqualTo("complete:1=etag1,2=etag2,3=etag3"));
    }

    [Test]
    public async Task OutputOfExactlyOnePartCompletesWithThatPart()
    {
        var target = new FakeTarget();
        await using (var stream = new MultipartUploadStream(target, "k", "text/csv", null, Part, default))
        {
            await stream.WriteAsync(new byte[Part]);
            await stream.CompleteAsync();
        }
        Assert.That(target.Calls, Is.EqualTo(new[] { "start", "part1", "complete:1=etag1" }));
    }

    [Test]
    public async Task AFailedPartAbortsOnDisposeAndNothingIsCompleted()
    {
        var target = new FakeTarget { FailPart = 2 };
        await using (var stream = new MultipartUploadStream(target, "k", "text/csv", null, Part, default))
        {
            Assert.ThrowsAsync<IOException>(async () => await stream.WriteAsync(new byte[Part * 2]));
        }
        Assert.That(target.Calls, Is.EqualTo(new[] { "start", "part1", "part2", "abort" }));
    }

    [Test]
    public async Task DisposingWithoutCompletingAbortsAndAFailingAbortDoesNotThrow()
    {
        var target = new FakeTarget { FailAbort = true };
        var stream = new MultipartUploadStream(target, "k", "text/csv", null, Part, default);
        await stream.WriteAsync(new byte[Part + 1]);
        await stream.DisposeAsync();
        Assert.That(target.Calls, Is.EqualTo(new[] { "start", "part1", "abort" }));
        Assert.That(stream.AbortFailed, Is.True);
        Assert.That(stream.CanWrite, Is.False);
    }

    [Test]
    public void PartsBelowTheS3MinimumAreRefused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new MultipartUploadStream(new FakeTarget(), "k", "text/csv", null, Part - 1, default));
    }
}

public class ExportCsvWriterTests
{
    private static SaveAuction Sold(string uuid, string itemUid, string seller = "seller", string bidder = "bidder", long price = 100)
        => new()
        {
            Uuid = uuid,
            Tag = "HYPERION",
            ItemName = "Heroic, \"Hyperion\"",
            HighestBidAmount = price,
            StartingBid = 10,
            Bin = true,
            Start = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            End = new DateTime(2020, 1, 2, 0, 0, 0, DateTimeKind.Utc),
            AuctioneerId = seller,
            Bids = new List<SaveBids>
            {
                new() { Bidder = "early", Amount = price / 2, Timestamp = new DateTime(2020, 1, 1, 1, 0, 0, DateTimeKind.Utc) },
                new() { Bidder = bidder, Amount = price, Timestamp = new DateTime(2020, 1, 1, 2, 0, 0, DateTimeKind.Utc) },
            },
            Enchantments = new List<Enchantment> { new() { Type = Enchantment.EnchantmentType.sharpness, Level = 5 } },
            FlatenedNBT = itemUid == null ? new Dictionary<string, string>() : new Dictionary<string, string> { ["uid"] = itemUid, ["b"] = "2", ["a"] = "1" },
            NbtData = new NbtData { data = new byte[] { 1, 2, 3 } },
            Coop = new List<string> { "m1", "m2" },
        };

    private static async IAsyncEnumerable<SaveAuction> Rows(params SaveAuction[] rows)
    {
        foreach (var row in rows)
        {
            await Task.Yield();
            yield return row;
        }
    }

    private static async Task<(int Count, string[] Lines)> Write(ExportCsvWriter writer, params SaveAuction[] rows)
    {
        var text = new StringWriter();
        var count = await writer.WriteAsync(Rows(rows), text);
        return (count, text.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries));
    }

    [Test]
    public async Task DefaultColumnsWithQuotingAndTheHighestBidder()
    {
        var (count, lines) = await Write(new ExportCsvWriter(), Sold("u1", "abc"));
        Assert.That(count, Is.EqualTo(1));
        Assert.That(lines[0], Is.EqualTo("uuid,itemTag,itemName,highestBidAmount,bin,startedAt,endedAt,sellerUuid,highestBidderUuid,itemUid"));
        Assert.That(lines[1], Is.EqualTo("u1,HYPERION,\"Heroic, \"\"Hyperion\"\"\",100,True,2020-01-01T00:00:00.0000000Z,2020-01-02T00:00:00.0000000Z,seller,bidder,abc"));
    }

    [Test]
    public async Task OnlyLastSaleKeepsTheFirstRowOfEachItemAndEveryRowWithoutUid()
    {
        var writer = new ExportCsvWriter(new[] { "uuid" }) { UniqueItems = true };
        var (count, lines) = await Write(writer, Sold("new", "abc"), Sold("old", "ABC"), Sold("other", "def"), Sold("s1", null), Sold("s2", null));
        Assert.That(count, Is.EqualTo(4));
        Assert.That(lines.Skip(1), Is.EqualTo(new[] { "new", "other", "s1", "s2" }));
    }

    [Test]
    public async Task OnlyLastSaleComparesHexUidsAsNumbersAndKeepsOtherUidsApart()
    {
        var writer = new ExportCsvWriter(new[] { "uuid" }) { UniqueItems = true };
        var (_, lines) = await Write(writer, Sold("a", "00000000000f"), Sold("b", "f"), Sold("c", "not-hex-uid"), Sold("d", "NOT-HEX-UID"), Sold("e", "0000000000000000000f"));
        Assert.That(lines.Skip(1), Is.EqualTo(new[] { "a", "c", "e" }));
    }

    [Test]
    public async Task UsersMatchSellerOrAnyBidderAndFiltersApply()
    {
        var writer = new ExportCsvWriter(new[] { "uuid" })
        {
            Users = new HashSet<string> { ExportCsvWriter.Normalize("EARLY") },
            Filter = a => a.HighestBidAmount >= 100,
        };
        var noEarly = Sold("x", "1");
        noEarly.Bids.RemoveAt(0);
        var (_, lines) = await Write(writer, Sold("cheap", "2", price: 50), Sold("ok", "3"), noEarly);
        Assert.That(lines.Skip(1), Is.EqualTo(new[] { "ok" }));
    }

    [Test]
    public async Task FullAuctionsHaveEveryBidEnchantmentNbtAndTheItemBytes()
    {
        Assert.That(ExportCsvWriter.Resolve(new[] { " FULL " }), Is.EqualTo(ExportCsvWriter.FullColumns));
        var (_, lines) = await Write(new ExportCsvWriter(new[] { "full" }), Sold("u1", "abc"));
        var header = lines[0].Split(',');
        Assert.That(header, Is.EqualTo(ExportCsvWriter.FullColumns));
        var row = lines[1];
        Assert.That(row, Does.Contain("early:50:2020-01-01T01:00:00.0000000Z;bidder:100:2020-01-01T02:00:00.0000000Z"));
        Assert.That(row, Does.Contain("sharpness:5"));
        Assert.That(row, Does.Contain("a=1;b=2;uid=abc"));
        Assert.That(row, Does.Contain("m1;m2"));
        Assert.That(row, Does.EndWith(",AQID"));
    }

    [Test]
    public void UnknownColumnsAreRejected()
    {
        var e = Assert.Throws<CoflnetException>(() => new ExportCsvWriter(new[] { "uuid", "password" }));
        Assert.That(e.Slug, Is.EqualTo("invalid_column"));
    }

    [Test]
    public void ACancelledExportStops()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var writer = new ExportCsvWriter(new[] { "uuid" }) { CancellationCheckInterval = 1 };
        Assert.CatchAsync<OperationCanceledException>(() => writer.WriteAsync(Rows(Sold("a", "1")), new StringWriter(), cts.Token));
    }
}

public class ExportServiceRuleTests
{
    private static ExportRequest Done(DateTime completed) => new()
    {
        JobId = Guid.NewGuid(),
        Status = ExportStatus.Done,
        CompletedAt = completed,
        S3Key = "exports/2026-12-01/x.csv",
        SignedUrl = "stale",
    };

    [Test]
    public void DoneJobsGetALinkSignedForTheTimeLeft()
    {
        var completed = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        TimeSpan? signedFor = null;
        var job = WithDownloadLink(Done(completed), completed.AddDays(2), (key, d) => { signedFor = d; return "https://signed/" + key; });
        Assert.That(job.SignedUrl, Is.EqualTo("https://signed/exports/2026-12-01/x.csv"));
        Assert.That(signedFor, Is.EqualTo(TimeSpan.FromDays(5)));
        Assert.That(job.SignedUrlExpiresAt, Is.EqualTo(completed.AddDays(7)));
    }

    [Test]
    public void SuccessMessageOnlyIncludesALinkWithAnExpiry()
    {
        var job = Done(DateTime.UtcNow);
        Assert.That(ExportSuccessMessage(job), Does.Not.Contain(job.SignedUrl));
        job.SignedUrlExpiresAt = DateTime.UnixEpoch.AddDays(1);
        Assert.That(ExportSuccessMessage(job), Does.Contain($"Download (until <t:86400:f>): {job.SignedUrl}"));
    }

    [Test]
    public void ExpiredAndUnfinishedJobsHaveNoLink()
    {
        var completed = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        var expired = WithDownloadLink(Done(completed), completed.AddDays(8), (_, _) => "x");
        Assert.That(expired.SignedUrl, Is.Null);
        Assert.That(expired.SignedUrlExpiresAt, Is.EqualTo(completed.AddDays(7)));

        var failed = Done(completed);
        failed.Status = ExportStatus.Failed;
        Assert.That(WithDownloadLink(failed, completed, (_, _) => "x").SignedUrl, Is.Null);
        Assert.That(failed.SignedUrlExpiresAt, Is.Null);
    }

    [Test]
    public void StoredCopyHasNoLink()
    {
        var job = Done(DateTime.UtcNow);
        job.SignedUrlExpiresAt = DateTime.UtcNow;
        var stored = job.ForStorage();
        Assert.That(stored.SignedUrl, Is.Null);
        Assert.That(stored.SignedUrlExpiresAt, Is.Null);
        Assert.That(job.SignedUrl, Is.EqualTo("stale"));
    }

    [TestCase("https://discord.com/api/webhooks/1/abc", true)]
    [TestCase("https://discordapp.com/api/webhooks/1/abc", true)]
    [TestCase("https://canary.discord.com/api/webhooks/1/abc", true)]
    [TestCase("https://ptb.discord.com/api/v10/webhooks/123/abc_DEF-1?wait=true", true)]
    [TestCase("https://discord.com/api/v10/webhooks/1/abc", true)]
    [TestCase(null, false)]
    [TestCase("", false)]
    [TestCase("not a url", false)]
    [TestCase("/api/webhooks/123/token", false)]
    [TestCase("https://example.test/api/webhooks/123/token", false)]
    [TestCase("https://discord.com.example.test/api/webhooks/123/token", false)]
    [TestCase("https://discord.com/api/vX/webhooks/1/abc", false)]
    [TestCase("https://discord.com/api/webhooks/abc/token", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc.def", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc/", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc/messages", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc/../def", false)]
    [TestCase("https://discord.com/api/webhooks/1/%61bc", false)]
    [TestCase("https://@discord.com/api/webhooks/1/abc", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc%2Fmessages", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc#fragment", false)]
    [TestCase("https://discord.com/api/webhooks/1/abc?bad query", false)]
    [TestCase("https://discord.com/api/webhooks/1", false)]
    [TestCase("https://discord.com/api/v10/channels/1/messages", false)]
    [TestCase("http://discord.com/api/webhooks/1/abc", false)]
    [TestCase("https://discord.com.evil.example/api/webhooks/1", false)]
    [TestCase("https://evil.example/?https://discord.com/api/webhooks/1", false)]
    [TestCase("https://discord.com:8443/api/webhooks/1/abc", false)]
    [TestCase("https://user@discord.com/api/webhooks/1/abc", false)]
    [TestCase("https://discord.com/api/v9/users/@me", false)]
    [TestCase("http://169.254.169.254/latest/meta-data", false)]
    public void OnlyDiscordWebhooksAreCalled(string url, bool allowed)
    {
        Assert.That(GetDiscordWebhookUri(url) != null, Is.EqualTo(allowed));
    }

    [Test]
    public void TheTimeRangeIsNotAnItemFilterInAnySpelling()
    {
        var filters = ItemFilters(new Dictionary<string, string> { ["EndAfter"] = "1", ["endbefore"] = "2", [" ENDAFTER "] = "3", ["Rarity"] = "EPIC" }, out _);
        Assert.That(filters.Keys, Is.EqualTo(new[] { "Rarity" }));
    }

    [Test]
    public void QueuedBooleanOutcomeIsCaseInsensitive()
    {
        var items = ItemFilters(new() { ["Sold"] = "True", ["Rarity"] = "EPIC" }, out var sold);
        Assert.That(sold, Is.True);
        Assert.That(items.Keys, Is.EqualTo(new[] { "Rarity" }));
    }

    [Test]
    public void RejectsUnknownExportOutcome()
    {
        var error = Assert.Throws<CoflnetException>(() => ItemFilters(new() { ["Sold"] = "sometimes" }, out _));
        Assert.That(error.Slug, Is.EqualTo("invalid_filter"));
    }

    [Test]
    public void FullExportsWeighDouble()
    {
        Assert.That(Weight(new ExportRequest()), Is.EqualTo(1));
        Assert.That(Weight(new ExportRequest { Columns = new List<string> { "full" } }), Is.EqualTo(FullWeight));
    }

    [Test]
    public void UnexpectedErrorsAreNotShownToUsers()
    {
        Assert.That(UserFacingError(new CoflnetException("end_in_future", "End time may not be in the future")), Is.EqualTo("End time may not be in the future"));
        Assert.That(UserFacingError(new InvalidDataException("Part 3 of X is labelled Y")), Does.Not.Contain("Part 3"));
    }
}

public class DiscordWebhookTests
{
    private sealed class WebhookHandler : DelegatingHandler
    {
        public Uri Destination;
        public HttpMethod Method;
        public string MediaType;
        public string Body;
        public bool Disposed;
        public bool Fail;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Destination = request.RequestUri;
            Method = request.Method;
            MediaType = request.Content.Headers.ContentType.MediaType;
            Body = await request.Content.ReadAsStringAsync(ct);
            if (Fail)
                throw new HttpRequestException($"Cannot post to {Destination}");
            return new HttpResponseMessage(HttpStatusCode.NoContent);
        }

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }

    private static RestClientOptions Options(WebhookHandler handler) => new()
    {
        ConfigureMessageHandler = inner =>
        {
            handler.InnerHandler = inner;
            return handler;
        }
    };

    private static ExportService NewService(ILogger<ExportService> logger) =>
        new(null, null, null, logger, new ConfigurationBuilder().Build());

    private static ExportRequest Job(string url) => new() { JobId = Guid.NewGuid(), DiscordWebhookUrl = url };

    [Test]
    public async Task PostsJsonWithoutMentionsToTheCanonicalUrl()
    {
        using var service = NewService(NullLogger<ExportService>.Instance);
        var handler = new WebhookHandler();
        var options = Options(handler);
        const string content = "@everyone \"quoted\"\n<@123> <@&456>";
        var job = Job(" https://discordapp.com:443/api/v10/webhooks/123/token_A-1?thread_id=456&wait=true ");
        await service.SendDiscordWebhook(job, content, "queued", options);

        Assert.That(handler.Destination?.AbsoluteUri, Is.EqualTo("https://discord.com/api/v10/webhooks/123/token_A-1?thread_id=456&wait=true"));
        Assert.That(handler.Method, Is.EqualTo(HttpMethod.Post));
        Assert.That(handler.MediaType, Is.EqualTo("application/json"));
        using var json = JsonDocument.Parse(handler.Body);
        Assert.That(json.RootElement.GetProperty("content").GetString(), Is.EqualTo(content));
        Assert.That(json.RootElement.GetProperty("allowed_mentions").GetProperty("parse").GetArrayLength(), Is.Zero);
        Assert.That(options.FollowRedirects, Is.False);
        Assert.That(options.Timeout, Is.EqualTo(TimeSpan.FromSeconds(20)));
        Assert.That(handler.Disposed, Is.True);
    }

    [Test]
    public async Task FailedSendLogsStatusWithoutTheWebhookUrl()
    {
        var logger = new ListLogger<ExportService>();
        using var service = NewService(logger);
        var handler = new WebhookHandler { Fail = true };
        var job = Job("https://canary.discord.com/api/webhooks/123/example");
        await service.SendDiscordWebhook(job, "content", "queued", Options(handler));

        var error = logger.Entries.Single(e => e.level == LogLevel.Error).message;
        Assert.That(error, Does.Contain(job.JobId.ToString()).And.Contain(nameof(HttpRequestException)));
        Assert.That(error, Does.Contain("queued").And.Contain("response status Error").And.Not.Contain("Cannot post").And.Not.Contain("example"));
        Assert.That(handler.Disposed, Is.True);
    }

    [TestCase("queued")]
    [TestCase("success")]
    [TestCase("failure")]
    public async Task ThrownWebhookErrorLogsOnlySafeDiagnostics(string context)
    {
        var logger = new ListLogger<ExportService>();
        using var service = NewService(logger);
        var job = Job("https://discord.com/api/webhooks/123/example");
        var options = new RestClientOptions
        {
            ConfigureMessageHandler = _ => throw new InvalidOperationException(job.DiscordWebhookUrl)
        };
        await service.SendDiscordWebhook(job, "content", context, options);

        var error = logger.Entries.Single(e => e.level == LogLevel.Error).message;
        Assert.That(error, Does.Contain(context).And.Contain(job.JobId.ToString()).And.Contain(nameof(InvalidOperationException)));
        Assert.That(error, Does.Not.Contain("example").And.Not.Contain("discord.com"));
    }

    [Test]
    public async Task SigningFailureIsLoggedSeparatelyAndSuccessStillLinksToExports()
    {
        var logger = new ListLogger<ExportService>();
        using var service = NewService(logger);
        var handler = new WebhookHandler();
        var job = Job("https://discord.com/api/webhooks/123/example");
        job.Status = ExportStatus.Done;
        job.CompletedAt = DateTime.UtcNow;
        job.S3Key = "exports/job.csv";
        await service.SendExportSuccessToDiscord(job, (_, _) => throw new IOException(job.DiscordWebhookUrl), Options(handler));

        var error = logger.Entries.Single(e => e.level == LogLevel.Error).message;
        Assert.That(error, Does.Contain("sign").And.Contain(job.JobId.ToString()).And.Contain(nameof(IOException)));
        Assert.That(error, Does.Not.Contain("example").And.Not.Contain("discord.com"));
        Assert.That(handler.Body, Does.Contain("finished").And.Contain("sky.coflnet.com/exports").And.Not.Contain("Download"));
    }

    [Test]
    public async Task InvalidStoredWebhookIsSkipped()
    {
        var logger = new ListLogger<ExportService>();
        using var service = NewService(logger);
        var handler = new WebhookHandler();
        var job = Job("https://discord.com/api/webhooks/1/example#fragment");
        await service.SendDiscordWebhook(job, "content", "success", Options(handler));
        Assert.That(handler.Destination, Is.Null);
        var warning = logger.Entries.Single(e => e.level == LogLevel.Warning && e.message.Contains("webhook")).message;
        Assert.That(warning, Does.Contain("success").And.Contain(job.JobId.ToString()).And.Not.Contain("example").And.Not.Contain("discord.com"));
    }

    [Test]
    public async Task MissingWebhookIsQuiet()
    {
        var logger = new ListLogger<ExportService>();
        using var service = NewService(logger);
        logger.Entries.Clear();
        await service.SendDiscordWebhook(Job(null), "content", "failure", Options(new WebhookHandler()));
        Assert.That(logger.Entries, Is.Empty);
    }
}

public class ExportQueueTests
{
    private static readonly DateTime T0 = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    [Test]
    public void UsersTakeTurnsAndEachUsersOldestRequestGoesFirst()
    {
        var queue = new ExportQueue();
        Guid Id(int n) => new Guid(n, 0, 0, new byte[8]);
        queue.Add(Id(1), "heavy", T0);
        queue.Add(Id(2), "heavy", T0.AddMinutes(1));
        queue.Add(Id(3), "heavy", T0.AddMinutes(2));
        queue.Add(Id(4), "light", T0.AddMinutes(3));
        queue.Add(Id(1), "heavy", T0); // already waiting

        Assert.That(queue.TryTake(out var first), Is.True);
        queue.Add(Id(5), "other", T0.AddMinutes(9));
        var taken = new List<Guid> { first };
        while (queue.TryTake(out var next))
            taken.Add(next);

        Assert.That(taken, Is.EqualTo(new[] { Id(1), Id(4), Id(5), Id(2), Id(3) }));
        Assert.That(queue.Count, Is.Zero);
    }

    [Test]
    public void RemovedJobsAreNotTaken()
    {
        var queue = new ExportQueue();
        var id = Guid.NewGuid();
        queue.Add(id, "u", T0);
        queue.Remove(id);
        Assert.That(queue.TryTake(out _), Is.False);
    }
}
