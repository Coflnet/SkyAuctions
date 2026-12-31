using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Cassandra;
using Cassandra.Data.Linq;
using Cassandra.Mapping;
using Coflnet.Sky.Auctions.Models;
using Coflnet.Sky.Auctions.Services;
using Coflnet.Sky.Core;
using Coflnet.Sky.Filter;
using fNbt.Tags;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using static Coflnet.Sky.Core.Enchantment;

namespace Coflnet.Sky.Auctions;
public class ScyllaService
{
    public ISession Session { get; set; }

    public const int MaxRandomItemUid = 9999;
    private const string AuctionsTableName = "weekly_auctions_2";
    private Table<ScyllaAuction> _auctionsTable;
    /// <summary>weekly_auctions_2, throws when its reads are switched off</summary>
    public Table<ScyllaAuction> AuctionsTable
    {
        get
        {
            TableOptions.AssertReadable();
            return PrivacyAuctionsTable;
        }
        set
        {
            _auctionsTable = value;
        }
    }
    /// <summary>
    /// weekly_auctions_2 for privacy exports and erasures, which have to work for as long as the table exists
    /// (<see cref="AuctionsTableExists"/>), whatever <see cref="TableOptions"/> say
    /// </summary>
    internal Table<ScyllaAuction> PrivacyAuctionsTable => _auctionsTable ??= GetWeeklyAuctionsTable();

    /// <summary>Whether weekly_auctions_2 is written and read</summary>
    public ScyllaAuctionTableOptions TableOptions { get; }
    private readonly IMariaDbAuctions mariaDb;

    /// <summary>
    /// Table of past queries for quick access
    /// </summary>
    public Table<QueryArchive> QueryArchiveTable { get; set; }
    private Table<CassandraBid> BidsTable { get; set; }
    private ILogger<ScyllaService> Logger { get; set; }

    private const string UpdateIdentityCql =
        "UPDATE weekly_auctions_2 SET auctioneer = ?, highestbidder = ?, profileid = ?, profilename = ?, coopname = ?, highestbiddername = ?, coop = ?, serialisedbids = ? "
        + "WHERE tag = ? AND timekey = ? AND issold = ? AND end = ? AND auctionuid = ?";
    private PreparedStatement updateIdentityStatement;

    /// <summary>
    /// Persists the identity columns of a row that was anonymized at read time. Replaceable for tests.
    /// </summary>
    internal Func<ScyllaAuction, Task> IdentityWriteBack { get; set; }
    private FilterEngine FilterEngine { get; set; }
    
    /// <summary>
    /// S3 storage for archived auctions (optional, can be null)
    /// </summary>
    private S3AuctionStorage S3Storage { get; set; }
    private ShadowReadService ShadowRead { get; set; }

    public ScyllaService(ISession session, ILogger<ScyllaService> logger, FilterEngine filterEngine, S3AuctionStorage s3Storage = null, ShadowReadService shadowRead = null,
        ScyllaAuctionTableOptions tableOptions = null, IMariaDbAuctions mariaDb = null)
    {
        TableOptions = tableOptions ?? new ScyllaAuctionTableOptions();
        this.mariaDb = mariaDb;
        Session = session;
        Logger = logger;
        FilterEngine = filterEngine;
        S3Storage = s3Storage;
        ShadowRead = shadowRead;
    }

    public async Task Create()
    {
        Logger.LogInformation("Creating tables, weekly_auctions_2 writes: {Write}, reads: {Read}", TableOptions.WriteEnabled, TableOptions.ReadEnabled);
        // drop tables
        //Session.Execute("DROP TABLE IF EXISTS auctions");
        var bidsTable = GetBidsTable();
        var queryTable = GetQueryArchiveTable();
        if (TableOptions.ReadEnabled)
            await CreateTable(AuctionsTable);
        await CreateTable(bidsTable);
        await CreateTable(queryTable);

        BidsTable = bidsTable;
        QueryArchiveTable = queryTable;
        Logger.LogInformation("Created tables");
        await Task.Delay(1000);
    }

    /// <summary>Creates a table if it is missing (a seam for tests)</summary>
    protected virtual Task CreateTable<T>(Table<T> table) => table.CreateIfNotExistsAsync();

    /// <summary>Whether weekly_auctions_2 still exists (a seam for tests)</summary>
    internal virtual async Task<bool> AuctionsTableExists()
    {
        var found = await Session.ExecuteAsync(new SimpleStatement(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", Session.Keyspace, AuctionsTableName));
        return !found.IsExhausted();
    }

    public async Task InsertAuction(SaveAuction auction)
    {
        TableOptions.AssertWritable();
        PlayerOptOut.Mask(auction);
        if (auction.AuctioneerId == null && auction.Tag == null && auction.HighestBidAmount == 0)
            return;
        ScyllaAuction converted = ToCassandra(auction);
        // check if exists
        var timeKey = GetWeekOrDaysSinceStart(auction.Tag, auction.End);
        var tag = GetTag(auction);
        var sold = converted.IsSold;
        var end = converted.End;
        var uid = converted.AuctionUid;
        var existing = await AuctionsTable.Where(a => a.Tag == tag && a.TimeKey == timeKey && a.IsSold && a.End == end && a.AuctionUid == uid)
                        .Select(a => new { a.Auctioneer, a.HighestBidAmount }).FirstOrDefault().ExecuteAsync();
        if (existing == default)
        {
            existing = await AuctionsTable.Where(a => a.Tag == tag && a.TimeKey == timeKey && !a.IsSold && a.End == end && a.AuctionUid == uid)
                        .Select(a => new { a.Auctioneer, a.HighestBidAmount }).FirstOrDefault().ExecuteAsync();
        }
        if (existing != default && converted.Auctioneer == existing.Auctioneer && existing.HighestBidAmount == converted.HighestBidAmount)
        {
            if (Random.Shared.NextDouble() < 0.01)
                Console.WriteLine("Already exists");
            return;
        }
        BatchStatement batch = new();
        var statement = AuctionsTable.Insert(converted).SetConsistencyLevel(ConsistencyLevel.LocalQuorum);
        foreach (var item in converted.Bids)
        {
            batch = batch.Add(GetBidsTableInstance().Insert(item));
        }
        batch = batch.Add(statement);
        batch.SetConsistencyLevel(ConsistencyLevel.LocalQuorum);
        batch.SetBatchType(BatchType.Unlogged);
        batch.SetRetryPolicy(new DefaultRetryPolicy());

        batch.SetRoutingKey(statement.RoutingKey);

        await Session.ExecuteAsync(batch).ConfigureAwait(false);
    }

    public static ScyllaAuction ToCassandra(SaveAuction auction)
    {
        var auctionUuid = Guid.Parse(auction.Uuid);
        auction = new SaveAuction(auction);
        var root = auction.NbtData?.Root() ?? new NbtCompound("i");
        if (auction.AnvilUses > 0 && !root.TryGet("anvil_uses", out _))
        {
            root.Add(new NbtInt("anvil_uses", auction.AnvilUses));
        }
        if (auction.Reforge != ItemReferences.Reforge.None && !root.TryGet("modifier", out _))
        {
            root.Add(new NbtString("modifier", auction.Reforge.ToString()));
        }
        auction.NbtData = new() { data = NBT.Bytes(root) };
        auction.SetFlattenedNbt(NBT.FlattenNbtData(auction.NbtData.Data));
        var colorString = auction.FlatenedNBT.GetValueOrDefault("color");
        int? color = null;
        if (colorString != null)
            color = (int)NBT.GetColor(colorString);
        var bids = auction.Bids?.Select(b => ToCassandra(b, Guid.Parse(auction.Uuid))).ToList();
        var enchants = auction.Enchantments.ToDictionary(e => e.Type == EnchantmentType.unknown ? ("unknown" + Random.Shared.Next(1, 20)) : e.Type.ToString(), e => (int)e.Level);
        var highestBidder = auction.Bids.Count == 0 ? Guid.Empty : Guid.Parse(auction.Bids.OrderByDescending(b => b.Amount).First().Bidder);
        var itemUuid = Guid.Parse(auction.FlatenedNBT.GetValueOrDefault("uuid") ?? "00000000-0000-0000-0000-" + auction.FlatenedNBT.GetValueOrDefault("uid", "000000000000"));
        var itemUid = long.Parse(auction.FlatenedNBT.GetValueOrDefault("uid", Random.Shared.Next(1, MaxRandomItemUid).ToString("x")), System.Globalization.NumberStyles.HexNumber);
        var isSold = auction.HighestBidAmount > 0 && auction.End < DateTime.UtcNow;
        var sellerUuid = Guid.Parse(auction.AuctioneerId ?? Guid.Empty.ToString());
        short timeKey = GetWeekOrDaysSinceStart(auction.Tag, auction.End);
        var converted = new ScyllaAuction()
        {
            Uuid = auctionUuid,
            Auctioneer = sellerUuid,
            Bin = auction.Bin,
            Category = auction.Category.ToString(),
            Coop = auction.Coop,
            Color = color,
            Enchantments = enchants,
            End = auction.End,
            HighestBidAmount = auction.HighestBidAmount,
            HighestBidder = highestBidder == Guid.Empty ? GetRandomGuid() : highestBidder,
            ItemName = auction.ItemName,
            Tag = GetTag(auction),
            Tier = auction.Tier.ToString(),
            StartingBid = auction.StartingBid,
            ItemUid = itemUid == 0 ? Random.Shared.Next(1, MaxRandomItemUid) : itemUid,
            ItemId = itemUuid,
            Start = auction.Start,
            ItemBytes = auction.NbtData?.data?.ToArray(),
            IsSold = isSold,
            ItemCreatedAt = auction.ItemCreatedAt,
            ProfileId = Guid.Parse(auction.ProfileId ?? auction.AuctioneerId ?? Guid.Empty.ToString()),
            NbtLookup = auction.FlatenedNBT,
            Count = auction.Count,
            Bids = bids,
            TimeKey = timeKey,
            AuctionUid = auction.UId,
        };
        return converted;
    }

    private static string GetTag(SaveAuction auction)
    {
        return auction.Tag ?? "unknown";
    }

    private static Guid GetRandomGuid()
    {
        // 00000000-0000-0000-0000-00000000xxxx generate random last 4 digits
        return Guid.Parse("00000000-0000-0000-0000-00000000" + Random.Shared.Next(1, int.MaxValue).ToString("X4").PadLeft(4, '0').Truncate(4));
    }
    public static short GetWeekOrDaysSinceStart(string tag, DateTime targetDate)
    {
        var startDate = new DateTime(2019, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var splitSize = 7d;
        if (tag == "ENCHANTED_BOOK" || tag == "unknown" || tag == null)
        {
            splitSize = 0.5;
            if (targetDate < new DateTime(2000, 6, 1))
            {
                return (short)Random.Shared.Next(0, 30);
            }
        }

        return (short)((targetDate.Ticks - startDate.Ticks) / TimeSpan.FromDays(splitSize).Ticks);
    }

    public Table<CassandraAuction> GetAuctionsTable()
    {
        var mapping = new MappingConfiguration()
            .Define(new Map<CassandraAuction>()
            .PartitionKey(t => t.Tag)
            // issold for selecting not sold auctions and checking if they were sold at a different time, auction uuid to allow storing auctions to be sold in the same second
            .ClusteringKey(new Tuple<string, SortOrder>("issold", SortOrder.Ascending), new("end", SortOrder.Descending), new("uuid", SortOrder.Descending))
            // secondary index
            .Column(t => t.Uuid, cm => cm.WithSecondaryIndex())
            .Column(t => t.Auctioneer, cm => cm.WithSecondaryIndex())
            .Column(t => t.HighestBidder, cm => cm.WithSecondaryIndex())
            .Column(t => t.ItemId, cm => cm.WithSecondaryIndex())
            .Column(t => t.Bids, cm => cm.Ignore())
        );
        return new Table<CassandraAuction>(Session, mapping, "auctions");
    }

    private Table<ScyllaAuction> GetWeeklyAuctionsTable()
    {
        var mapping = new MappingConfiguration()
            .Define(new Map<ScyllaAuction>()
            .PartitionKey(t => t.Tag, t => t.TimeKey)
            .ClusteringKey(new Tuple<string, SortOrder>("issold", SortOrder.Ascending), new("end", SortOrder.Descending), new("auctionuid", SortOrder.Descending))
            // secondary index
            .Column(t => t.AuctionUid, cm => cm.WithSecondaryIndex())
            .Column(t => t.ItemUid, cm => cm.WithSecondaryIndex())
            .Column(t => t.Auctioneer, cm => cm.WithSecondaryIndex())
            .Column(t => t.HighestBidder, cm => cm.WithSecondaryIndex())
            .Column(t => t.Bids, cm => cm.Ignore())
        );
        return new Table<ScyllaAuction>(Session, mapping, AuctionsTableName);
    }

    private Table<QueryArchive> GetQueryArchiveTable()
    {
        var mapping = new MappingConfiguration()
            .Define(new Map<QueryArchive>()
            .PartitionKey(t => t.Tag, t => t.FilterKey)
            .ClusteringKey(t => t.End)
        );
        return new Table<QueryArchive>(Session, mapping, "query_archive");
    }

    public async Task InsertBid(SaveBids bid, Guid guid)
    {
        MaskBid(bid);
        await GetBidsTableInstance().Insert(ToCassandra(bid, guid)).ExecuteAsync();
    }

    private static CassandraBid ToCassandra(SaveBids bid, Guid auctionUuid)
    {
        return new CassandraBid()
        {
            Amount = bid.Amount,
            AuctionUuid = auctionUuid,
            BidderUuid = Guid.Parse(bid.Bidder),
            Timestamp = bid.Timestamp,
            ProfileId = bid.ProfileId == "unknown" ? Guid.Parse("00000000-0000-0000-0000-000000000001") : Guid.Parse(bid.ProfileId ?? bid.Bidder)
        };
    }

    /// <summary>Rewrites only the identity columns of the row</summary>
    internal async Task UpdateAuctionIdentity(ScyllaAuction row)
    {
        updateIdentityStatement ??= await Session.PrepareAsync(UpdateIdentityCql);
        var bound = updateIdentityStatement.Bind(
            row.Auctioneer, row.HighestBidder, row.ProfileId, row.ProfileName, row.CoopName, row.HighestBidderName, row.Coop, row.SerialisedBids,
            row.Tag, row.TimeKey, row.IsSold, DateTime.SpecifyKind(row.End, DateTimeKind.Utc), row.AuctionUid);
        bound.SetConsistencyLevel(ConsistencyLevel.LocalQuorum);
        await Session.ExecuteAsync(bound).ConfigureAwait(false);
    }

    /// <summary>
    /// Central row to SaveAuction conversion for reads of weekly_auctions_2. Rows that still reference an opted out player
    /// (coop members are not indexed so they can't be erased eagerly) are anonymized, returned anonymized and the identity
    /// columns are written back once (fire and forget, failures are logged only).
    /// </summary>
    internal SaveAuction ReadRow(CassandraAuction row)
    {
        var converted = CassandraToOld(row);
        if (row is not ScyllaAuction scyllaRow)
            return converted;
        // cheap checks first, bids are already deserialized in the converted auction
        if (!PlayerPrivacyService.RowColumnsInvolveOptedOut(scyllaRow) && !OptOutScrubber.ContainsOptedOut(converted))
            return converted;
        if (!PlayerPrivacyService.AnonymizeRowForOptedOut(scyllaRow))
            return converted;
        _ = WriteBackIdentity(scyllaRow);
        return CassandraToOld(scyllaRow);
    }

    private async Task WriteBackIdentity(ScyllaAuction row)
    {
        try
        {
            await (IdentityWriteBack ?? UpdateAuctionIdentity)(row).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            Logger.LogError(e, "Failed to write back anonymized auction {Tag} {AuctionUid}", row.Tag, row.AuctionUid);
        }
    }

    public async Task<SaveAuction[]> GetAuction(Guid uuid)
    {
        var uid = AuctionService.Instance.GetId(uuid.ToString("N"));
        var auctions = TableOptions.ReadEnabled ? await FindRows(uid) : Array.Empty<ScyllaAuction>();
        
        // If not found in ScyllaDB and S3 storage is available, try S3
        if (auctions.Length == 0 && S3Storage != null)
        {
            Logger.LogDebug("Auction {Uuid} not found in ScyllaDB, checking S3", uuid);
            var s3Auction = await S3Storage.GetAuctionByUuid(uuid, uid);
            if (s3Auction != null)
            {
                Logger.LogInformation("Found auction {Uuid} in S3 storage", uuid);
                return new[] { s3Auction };
            }
        }
        
        return auctions.Select(ReadRow).ToArray();
    }

    /// <summary>The stored versions of an auction (a seam for tests)</summary>
    internal virtual async Task<ScyllaAuction[]> FindRows(long uid)
        => (await AuctionsTable.Where(a => a.AuctionUid == uid).ExecuteAsync()).ToArray();

    public async Task<SaveAuction> GetCombinedAuction(Guid uuid)
    {
        return CombineVersions(await GetAuction(uuid));
    }

    public SaveAuction CombineVersions(SaveAuction[] auctions)
    {
        var combined = auctions //.Where(a => a.AuctioneerId != a.Uuid) // exclude auctions where archiving was messed up
        .Aggregate((a, b) =>
        {
            // add unique bids
            a.Bids.AddRange(b.Bids.Where(b => !a.Bids.Any(a => a.Amount == b.Amount)));
            // add unique coop members
            if (a.CoopMembers?.Count == 0) // not present in sells endpoint
                a.CoopMembers = b.CoopMembers;
            if (a.StartingBid == 0) // not present in sells endpoint
                a.StartingBid = b.StartingBid;
            if (a.Category == Category.UNKNOWN) // not present in sells endpoint
                a.Category = b.Category;
            if (a.Start == default) // not present in sells endpoint
                a.Start = b.Start;
            if (a.ProfileId == a.AuctioneerId) // it defaults to the auctioneer id
                a.ProfileId = b.ProfileId;
            if (a.Bids?.Count > 0)
            {
                a.HighestBidAmount = a.Bids.Max(b => b.Amount);
            }
            return a;
        });
        return combined;
    }

    public static SaveAuction CassandraToOld(CassandraAuction auction)
    {
        var nbtLookup = auction.NbtLookup ?? new Dictionary<string, string>();
        var category = Enum.TryParse<Category>(auction.Category, out var parsedCategory) ? parsedCategory : Category.UNKNOWN;
        var tier = Enum.TryParse<Tier>(auction.Tier?.Replace("SUPREME", "DIVINE"), out var parsedTier) ? parsedTier : Tier.UNKNOWN;
        var modifier = nbtLookup.GetValueOrDefault("modifier");
        var reforge = Enum.TryParse<ItemReferences.Reforge>(modifier, out var parsedReforge) ? parsedReforge : ItemReferences.Reforge.None;

        return new SaveAuction()
        {
            AuctioneerId = auction.Auctioneer.ToString("N"),
            Bin = auction.Bin,
            Category = category,
            Coop = auction.Coop,
            End = auction.End,
            HighestBidAmount = auction.HighestBidAmount,
            ItemName = auction.ItemName,
            Tag = auction.Tag,
            Tier = tier,
            StartingBid = auction.StartingBid,
            FlatenedNBT = nbtLookup,
            ItemCreatedAt = auction.ItemCreatedAt,
            ProfileId = auction.ProfileId.ToString("N"),
            Uuid = auction.Uuid.ToString("N"),
            Count = auction.Count,

            AnvilUses = short.TryParse(nbtLookup.GetValueOrDefault("anvil_uses", "0"), out var anvilUses) ? anvilUses : (short)0,
            Reforge = reforge,
            Bids = auction.Bids?.Select(b => new SaveBids()
            {
                Amount = b.Amount,
                AuctionId = b.AuctionUuid.ToString("N"),
                Bidder = b.BidderUuid.ToString("N"),
                Timestamp = b.Timestamp,
                ProfileId = b.ProfileId.ToString("N"),
            }).ToList() ?? new List<SaveBids>(),
            NbtData = new NbtData()
            {
                data = auction.ItemBytes
            },
            Enchantments = auction.Enchantments?.Select(e => new Enchantment()
            {
                Level = (byte)e.Value,
                Type = Enum.TryParse<EnchantmentType>(e.Key, out var parsed) ? parsed : EnchantmentType.unknown,
            }).ToList() ?? new List<Enchantment>(),
            UId = auction is ScyllaAuction scyllaAuction && scyllaAuction.AuctionUid != 0
                ? scyllaAuction.AuctionUid
                : AuctionService.Instance.GetId(auction.Uuid.ToString("N")),
            Start = auction.Start,
        };
    }

    /// <summary>
    /// Auctions a player created. While new auctions are written to Scylla they come from there. Otherwise the newest come from
    /// MariaDB, continued with the older ones Scylla still has while its reads are on.
    /// </summary>
    public async Task<IEnumerable<SaveAuction>> GetRecentFromPlayer(Guid playerUuid, DateTime before, int amount)
    {
        if (TableOptions.WriteEnabled)
            return await GetPlayerFromScylla(playerUuid, before, amount);
        var recent = await mariaDb.ReadPlayerAsync(playerUuid, before, amount);
        if (!TableOptions.ReadEnabled || recent.Count >= amount)
            return recent;
        // Scylla can also return both versions (listed and sold) of every auction MariaDB has
        var older = await GetPlayerFromScylla(playerUuid, before, amount + 2 * recent.Count);
        // MariaDB first: it wins over the versions Scylla has of the same auction
        return recent.Concat(older.Where(a => a.End < before))
            .DistinctBy(a => AuctionIdentity.NormalizeUuid(a.Uuid))
            .OrderByDescending(a => a.End).Take(amount).ToList();
    }

    /// <summary>The auctions of a player in Scylla in no particular order (a seam for tests)</summary>
    internal virtual async Task<List<SaveAuction>> GetPlayerFromScylla(Guid playerUuid, DateTime before, int amount)
    {
        var minTime = before - TimeSpan.FromDays(30);
        var statement = AuctionsTable.Where(a => a.Auctioneer == playerUuid).AllowFiltering().Take(amount);
        statement.EnableTracing();
        var result = (await statement.ExecuteAsync()).ToList();
        Console.WriteLine($"Received {result.Count} auctions");
        Console.WriteLine("\n" + statement.QueryTrace + "\n" + statement.QueryTrace.Events.Count);
        // log the query trace formatted
        Console.WriteLine(JsonConvert.SerializeObject(statement.QueryTrace.Events.Select(s => s.ToString()), Formatting.Indented));
        Console.WriteLine(JsonConvert.SerializeObject(statement.QueryTrace.Parameters));
        Console.WriteLine(JsonConvert.SerializeObject(statement.QueryTrace.RequestType));
        var converted = result.Select(ReadRow).ToList();
        if (ShadowRead != null && ShadowRead.IsEnabled)
        {
            ShadowRead.ComparePlayer(playerUuid, converted);
        }
        return converted;
    }

    public async Task<IEnumerable<AveragePrice>> GetSoldAuctionsBetween(string itemTag, DateTime start, DateTime end)
    {
        var result = await AuctionsTable.Where(a => a.Tag == itemTag && a.End > start && a.End < end).Select(a => new { a.Tag, a.End, a.HighestBidAmount }).ExecuteAsync();
        return result.GroupBy(a => (a.Tag, a.End.Hour)).Select(g => new AveragePrice()
        {
            Avg = g.Average(a => a.HighestBidAmount),
            Min = g.Min(a => a.HighestBidAmount),
            Max = g.Max(a => a.HighestBidAmount),
            Volume = g.Count(),
            Date = g.First().End,
        });
    }

    private static void MaskBid(SaveBids bid)
    {
        if (PlayerOptOut.IsOptedOut(bid.Bidder))
            PlayerOptOut.Anonymize(bid);
        else if (PlayerOptOut.IsOptedOut(bid.ProfileId))
            bid.ProfileId = null;
    }

    /// <summary>The bids table, created lazily so it is usable before <see cref="Create"/> ran</summary>
    internal Table<CassandraBid> GetBidsTableInstance() => BidsTable ??= GetBidsTable();

    private Table<CassandraBid> GetBidsTable()
    {
        var mapping = new MappingConfiguration()
            .Define(new Map<CassandraBid>()
            .PartitionKey(t => t.BidderUuid).ClusteringKey(new Tuple<string, SortOrder>("timestamp", SortOrder.Descending))
            // secondary index
            .Column(t => t.AuctionUuid, cm => cm.WithSecondaryIndex())
        );
        return new Table<CassandraBid>(Session, mapping, "bids");
    }

    internal Task InsertAuctions(IEnumerable<SaveAuction> auctions)
    {
        if (auctions == null)
            return Task.CompletedTask;
        return Parallel.ForEachAsync(auctions, async (a, t) =>
        {
            try
            {
                await InsertAuction(a);
            }
            catch (Exception e)
            {
                Logger.LogError(e, "Failed to insert auction\n" + JsonConvert.SerializeObject(a));
            }
        });
    }

    internal virtual async Task InsertAuctionsOfTag(IEnumerable<SaveAuction> auctions)
    {
        TableOptions.AssertWritable();
        auctions = auctions.ToList();
        foreach (var auction in auctions)
            PlayerOptOut.Mask(auction);
        var tag = auctions.First().Tag;
        if (!auctions.All(a => a.Tag == tag))
            throw new ArgumentException("All auctions must have the same tag");
        var batch = new BatchStatement();
        Statement statement = null;
        try
        {
            await AssignExistingData(auctions);
        }
        catch (System.Exception e)
        {
            Logger.LogError(e, "Failed to assign existing data");
        }
        // insert
        foreach (var a in auctions)
        {
            statement = AuctionsTable.Insert(ToCassandra(a));
            var time = a.Bids?.Select(b => b.Timestamp).DefaultIfEmpty(a.Start).Max() ?? a.Start;
            statement.SetTimestamp(time);
            batch.Add(statement);
        }
        batch.SetRoutingKey(statement.RoutingKey);
        await Session.ExecuteAsync(batch);
    }

    private async Task AssignExistingData(IEnumerable<SaveAuction> auctions)
    {
        // auctions without start are from the sells endpoint and are missing some info that might was available when the auction was created
        var lookup = auctions
            .Where(a => a.Start == default && a.End > DateTime.UtcNow - TimeSpan.FromDays(14))
            .ToLookup(a => Guid.Parse(a.Uuid));
        if (!lookup.Any())
            return;
        // find and delete not sold auctions
        var ids = lookup.Select(a => a.Key).ToList();
        var minEnd = lookup.Select(a => a.Min(a => a.End)).Min();
        var maxEnd = lookup.Select(a => a.Max(a => a.End)).Max() + TimeSpan.FromDays(14);
        var tag = lookup.First().First().Tag;
        var currentWeek = GetWeekOrDaysSinceStart(tag, auctions.Max(a => a.End));
        var fourWeeksBefore = Enumerable.Range(currentWeek - 1, 4).Select(i => (short)i).ToList();
        var result = (await AuctionsTable.Where(a => ids.Contains(a.Uuid) && fourWeeksBefore.Contains(a.TimeKey) && !a.IsSold && a.End < maxEnd && a.End > minEnd && a.Tag == tag).AllowFiltering().ExecuteAsync()).ToList();
        Logger.LogInformation($"Found {result.Count()} auctions to retrofit from {auctions.Count()} auctions");
        foreach (var a in result)
        {
            if (!lookup.Contains(a.Uuid))
            {
                Logger.LogError($"Auction {a.Uuid} not found in lookup, first match {ids.FirstOrDefault()}");
                continue;
            }
            var match = lookup[a.Uuid].First();
            match.Start = a.Start;
            match.Count = a.Count;
            match.ItemCreatedAt = a.ItemCreatedAt;
            match.ItemName = a.ItemName;
            match.ProfileId = a.ProfileId.ToString();
            match.Bin = a.Bin;
            match.StartingBid = a.StartingBid;
            PlayerOptOut.Mask(match); // the loaded row may still carry an opted out profile id

            Console.WriteLine($"retrofitted {match.Uuid} {match.ItemName} {match.Start} {match.Count} {match.ItemCreatedAt} {match.ProfileId} {match.Bin} {match.StartingBid}");

            //statement = AuctionsTable.Delete(a);
            //batch.Add(statement);
        }
    }

    internal virtual async Task InsertBids(IEnumerable<SaveBids> bids)
    {
        if (bids == null)
            return;
        var batch = new BatchStatement();
        Statement statement = null;
        foreach (var b in bids)
        {
            MaskBid(b);
            statement = GetBidsTableInstance().Insert(ToCassandra(b, Guid.Parse(b.AuctionId)));
            batch.Add(statement);
        }
        batch.SetRoutingKey(statement.RoutingKey);
        await Session.ExecuteAsync(batch).ConfigureAwait(false);
    }

    internal async Task<PriceSumary> GetSumary(string itemTag, Dictionary<string, string> dictionary)
    {
        var days = 2d;
        if (dictionary.Remove("days", out var d))
        {
            if (!double.TryParse(d, out days))
            {
                days = 2d;
            }
            // max 2 days, positive
            days = Math.Min(2, Math.Max(0, days));
        }
        var sold = TableOptions.WriteEnabled ? await GetSoldFromScylla(itemTag, days) : await GetSoldFromMariaDb(itemTag, days);
        var result = FilterEngine.Filter(sold, dictionary).ToList();
        if (result.Count == 0)
            return new PriceSumary();
        if (result.GroupBy(a => a.Uuid).Any(g => g.Count() > 1))
            throw new Exception("Duplicate auctions");
        return new PriceSumary()
        {
            Mean = result.Average(a => a.HighestBidAmount),
            Min = result.Min(a => a.HighestBidAmount),
            Max = result.Max(a => a.HighestBidAmount),
            Volume = result.Count(),
            Med = result.OrderBy(a => a.HighestBidAmount).Skip(result.Count() / 2).First().HighestBidAmount,
            Mode = result.GroupBy(a => a.HighestBidAmount).OrderByDescending(g => g.Count()).First().Key,
        };
    }

    private async Task<List<SaveAuction>> GetSoldFromMariaDb(string itemTag, double days)
    {
        var end = DateTime.UtcNow;
        var sold = new List<SaveAuction>();
        await foreach (var auction in mariaDb.ReadEndedAsync(itemTag, end.AddDays(-days), end, sold: true, default))
            sold.Add(auction);
        return sold;
    }

    /// <summary>Auctions sold in the last days in Scylla (a seam for tests)</summary>
    internal virtual async Task<List<SaveAuction>> GetSoldFromScylla(string itemTag, double days)
    {
        var currentMonth = GetWeekOrDaysSinceStart(itemTag, DateTime.UtcNow);
        var previousMonth = currentMonth - 1;
        var batch = await AuctionsTable.Where(a => a.Tag == itemTag && (a.TimeKey == currentMonth || a.TimeKey == previousMonth)
                    && a.End > DateTime.UtcNow - TimeSpan.FromDays(days) && a.End < DateTime.UtcNow && a.IsSold).ExecuteAsync();

        var rows = batch.ToList();
        if (ShadowRead != null && ShadowRead.IsEnabled)
        {
            // Shadow read against the S3 archive for the current month - useful once live mirroring is on.
            ShadowRead.CompareTagMonth("sumary", itemTag, DateTime.UtcNow, rows.Select(ReadRow).ToList());
        }
        return rows.Select(ReadRow).ToList();
    }
    public async Task<List<SaveAuction>> GetRecentBatch(string itemTag)
    {
        var currentMonth = GetWeekOrDaysSinceStart(itemTag, DateTime.UtcNow);
        var batch = await AuctionsTable.Where(a => a.Tag == itemTag && a.TimeKey == currentMonth && a.End > DateTime.UtcNow - TimeSpan.FromDays(2) && a.IsSold)
                    .OrderByDescending(a => a.End).Take(1000).ExecuteAsync();
        return batch.Select(ReadRow).ToList();
    }
}