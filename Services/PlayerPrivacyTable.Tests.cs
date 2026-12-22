using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading.Tasks;
using Cassandra;
using Coflnet.Sky.Auctions.Models;
using Coflnet.Sky.Core;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using NUnit.Framework;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Privacy export and erase against the statements that reach Scylla: they use weekly_auctions_2 for as long as it exists, whatever the
/// SCYLLA_AUCTIONS settings, and never report success when Scylla fails.
/// </summary>
public class PlayerPrivacyTableTests
{
    private const string TableCheck = "system_schema.tables";
    private const string AuctionsTable = "FROM weekly_auctions_2";
    private static readonly Guid Player = Guid.Parse(PlayerOptOut.LegacyPlayerUuids[0]);
    private static readonly Guid Other = Guid.Parse("22222222222222222222222222222222");
    private static readonly Guid Sold = Guid.Parse("10000000000000000000000000000001");
    private static readonly Guid BidOn = Guid.Parse("20000000000000000000000000000002");
    private static readonly DateTimeOffset End = new(2023, 3, 5, 12, 0, 0, TimeSpan.Zero);

    /// <summary>write setting, read setting</summary>
    private static readonly object[] Combinations =
    {
        new object[] { true, true }, new object[] { false, true }, new object[] { true, false }, new object[] { false, false }
    };

    [SetUp]
    public void SetUp() => PlayerOptOut.ResetMemory();

    [TearDown]
    public void TearDown() => PlayerOptOut.ResetMemory();

    /// <summary>Rows of a query, by column name</summary>
    private class Rows : RowSet
    {
        private readonly List<Row> rows;

        public Rows(params Dictionary<string, object>[] rows)
        {
            Columns = rows.SelectMany(r => r.Keys).Distinct().Select((name, i) => new CqlColumn { Name = name, Index = i, Type = rows[0][name].GetType() }).ToArray();
            this.rows = rows.Select(r => (Row)new FakeRow(Columns.Select(c => r[c.Name]).ToArray())).ToList();
        }

        public override bool IsExhausted() => rows.Count == 0;
        public override IEnumerator<Row> GetEnumerator() => rows.GetEnumerator();
    }

    private class FakeRow(object[] values) : Row
    {
        public override bool IsNull(int index) => values[index] == null;
        public override T GetValue<T>(int index) => (T)values[index];
    }

    /// <summary>A session with one auction the player sold and one the player bid on.</summary>
    private class FakeScylla
    {
        public readonly ConcurrentQueue<(string Cql, object[] Values)> Statements = new();
        public bool TableExists = true;
        /// <summary>Statements containing this text fail</summary>
        public string Failing;
        private readonly ConcurrentDictionary<IStatement, (string Cql, object[] Values)> bound = new();

        public PlayerPrivacyService Service(bool write, bool read)
        {
            var session = new Mock<ISession>();
            session.Setup(s => s.Cluster).Returns(Cluster.Builder().AddContactPoint("127.0.0.1").Build());
            session.Setup(s => s.Keyspace).Returns("sky_auctions");
            session.Setup(s => s.PrepareAsync(It.IsAny<string>())).Returns((string cql) => Task.FromResult(Prepare(cql)));
            session.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>())).Returns((IStatement s) => Execute(s));
            session.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>(), It.IsAny<string>())).Returns((IStatement s, string _) => Execute(s));
            var scylla = new ScyllaService(session.Object, NullLogger<ScyllaService>.Instance, null, tableOptions: new(write, read));
            return new PlayerPrivacyService(new ScyllaPlayerPrivacyStore(scylla), NullLogger<PlayerPrivacyService>.Instance);
        }

        public bool Reached(string text) => Statements.Any(s => s.Cql.Contains(text, StringComparison.OrdinalIgnoreCase));

        private PreparedStatement Prepare(string cql)
        {
            var prepared = new Mock<PreparedStatement>();
            prepared.Setup(p => p.Bind(It.IsAny<object[]>())).Returns((object[] values) =>
            {
                var statement = new BoundStatement();
                bound[statement] = (cql, values);
                return statement;
            });
            return prepared.Object;
        }

        private Task<RowSet> Execute(IStatement statement)
        {
            var (cql, values) = statement is SimpleStatement simple ? (simple.QueryString, simple.QueryValues) : bound[statement];
            Statements.Enqueue((cql, values));
            if (Failing != null && cql.Contains(Failing, StringComparison.OrdinalIgnoreCase))
                return Task.FromException<RowSet>(new ServerErrorException("synthetic"));
            return Task.FromResult(Answer(cql, values));
        }

        private RowSet Answer(string cql, object[] values)
        {
            if (cql.Contains(TableCheck))
                return TableExists && values.SequenceEqual(new object[] { "sky_auctions", "weekly_auctions_2" })
                    ? new Rows(new Dictionary<string, object> { ["table_name"] = "weekly_auctions_2" }) : new Rows();
            if (cql.Contains("UPDATE") || cql.Contains("DELETE"))
                return new Rows();
            if (cql.Contains("FROM bids"))
                return new Rows(new Dictionary<string, object> { ["bidderuuid"] = Player, ["auctionuuid"] = BidOn, ["timestamp"] = End.UtcDateTime, ["amount"] = 5L });
            if (values.Contains(Player))
                return new Rows(Auction(Sold, Player, Other));
            return new Rows(Auction(BidOn, Other, Player));
        }

        private static Dictionary<string, object> Auction(Guid uuid, Guid seller, Guid bidder) => new()
        {
            ["uuid"] = uuid,
            ["auctionuid"] = AuctionService.Instance.GetId(uuid.ToString("N")),
            ["tag"] = "HYPERION",
            ["timekey"] = (short)200,
            ["issold"] = true,
            ["end"] = End.UtcDateTime,
            ["auctioneer"] = seller,
            ["highestbidder"] = bidder,
        };
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task AnExistingTableIsExportedAndErasedWhateverTheSettings(bool write, bool read)
    {
        var scylla = new FakeScylla();

        var export = await scylla.Service(write, read).Export(Player);
        var erased = await scylla.Service(write, read).Erase(Player, export);

        Assert.That(export.Auctions.Select(a => a.Uuid), Is.EquivalentTo(new[] { Sold, BidOn }), "by seller and by the uuid of a bid");
        Assert.That((erased.AuctionsRewritten, erased.BidsDeleted), Is.EqualTo((2, 1)));
        var updates = scylla.Statements.Where(s => s.Cql.StartsWith("UPDATE weekly_auctions_2")).ToList();
        Assert.That(updates, Has.Count.EqualTo(2));
        Assert.That(updates.SelectMany(u => u.Values).Contains(Player), Is.False);
    }

    [Test]
    public async Task ADroppedTableIsNotQueriedAndTheBidsAreStillErased()
    {
        var scylla = new FakeScylla { TableExists = false };

        var export = await scylla.Service(false, false).Export(Player);
        var erased = await scylla.Service(false, false).Erase(Player, export);

        Assert.That(export.Auctions, Is.Empty);
        Assert.That((erased.AuctionsRewritten, erased.BidsDeleted), Is.EqualTo((0, 1)));
        Assert.That(scylla.Reached(AuctionsTable), Is.False);
    }

    [TestCase(TableCheck, true)]
    [TestCase(TableCheck, false)]
    [TestCase(AuctionsTable, true)]
    [TestCase(AuctionsTable, false)]
    public async Task AScyllaErrorFailsExportAndEraseBeforeAnythingIsErased(string failing, bool on)
    {
        var export = await new FakeScylla().Service(on, on).Export(Player);
        // what an export without the failing lookup would hold: must not be accepted as the complete data
        var withoutAuctions = new PlayerExport { PlayerUuid = export.PlayerUuid, Bids = export.Bids };
        var scylla = new FakeScylla { Failing = failing };

        Assert.ThrowsAsync<ServerErrorException>(() => scylla.Service(on, on).Export(Player));
        Assert.ThrowsAsync<ServerErrorException>(() => scylla.Service(on, on).Erase(Player, export));
        Assert.ThrowsAsync<ServerErrorException>(() => scylla.Service(on, on).Erase(Player, withoutAuctions));
        Assert.That(scylla.Reached("UPDATE") || scylla.Reached("DELETE"), Is.False);
    }

    [Test]
    public void AFailedRewriteFailsTheEraseAndKeepsTheBids()
    {
        var scylla = new FakeScylla { Failing = "UPDATE weekly_auctions_2" };

        Assert.ThrowsAsync<ServerErrorException>(async () => await scylla.Service(false, false).Erase(Player, await scylla.Service(false, false).Export(Player)));
        Assert.That(scylla.Reached("DELETE"), Is.False, "the bids are what finds the auctions on the next try");
    }

    [TestCaseSource(nameof(Combinations))]
    public async Task TheExportSaysWhetherCoopAuctionsAreScrubbedOnRead(bool write, bool read)
    {
        var note = (await new FakeScylla().Service(write, read).Export(Player)).NotCovered;

        Assert.That(note, read ? Does.Contain("scrubbed lazily at read time. S3") : Does.Contain("NOT scrubbed").And.Contain("until the table is dropped"));
        Assert.That(note, Does.Contain("S3 auction archive blobs").And.Contain("ArchiveV2"));
    }
}
