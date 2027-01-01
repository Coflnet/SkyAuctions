using Coflnet.Sky.Auctions.Archive;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>The auction archive v2 as an export reads it.</summary>
public interface IExportArchive
{
    /// <summary>
    /// The archived months (<c>yyyyMM</c>) of a tag with whether the archive is complete for them: true once the Scylla-only rows were merged
    /// (phase 2: the part sources are scylla/merged or the month's sentinel has <c>scylla_at</c>). Empty when the tag has none.
    /// </summary>
    Task<IReadOnlyDictionary<int, bool>> ArchivedMonthsAsync(string tag, CancellationToken ct);

    /// <summary>Auctions of an archived month ending in [<paramref name="from"/>, <paramref name="to"/>), newest first.</summary>
    IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, int month, DateTime from, DateTime to, bool? sold, CancellationToken ct);
}

/// <summary>A database source for ended auctions.</summary>
public interface IExportLive
{
    /// <summary>Auctions ending in [<paramref name="from"/>, <paramref name="to"/>), newest first.</summary>
    IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime from, DateTime to, bool? sold, CancellationToken ct);
}

/// <summary>The auctions in MariaDB, for everything that needs recent ones.</summary>
public interface IMariaDbAuctions : IExportLive
{
    /// <summary>The newest auctions a player created that ended before <paramref name="before"/>, newest first. Empty for opted-out players.</summary>
    Task<List<SaveAuction>> ReadPlayerAsync(Guid player, DateTime before, int amount);
}

/// <summary>
/// Ended auctions, newest month first. Months still open or missing from the archive come from MariaDB.
/// Closed, published months come from the archive, supplemented by missing Scylla rows (by auction uuid)
/// until the merge is complete. A failing read fails the export instead of leaving a month out.
/// The range is (start, end] like the EndAfter/EndBefore filters of the old export.
/// </summary>
public class ExportRowSource
{
    /// <summary>No auction data exists before this month, earlier dates are not read.</summary>
    public const int FirstMonth = ArchiveMonths.IndexEpochMonth;

    private readonly IExportArchive archive;
    private readonly IExportLive live;
    private readonly IExportLive scylla;

    /// <param name="archive">Null when the archive is not configured: then every month is read from MariaDB.</param>
    /// <param name="live">The MariaDB source.</param>
    /// <param name="scylla">The source for missing rows of partially archived months, or null when Scylla auction reads are disabled.</param>
    public ExportRowSource(IExportArchive archive, IExportLive live, IExportLive scylla)
    {
        this.archive = archive;
        this.live = live ?? throw new ArgumentNullException(nameof(live));
        this.scylla = scylla;
    }

    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    /// <summary>Called with the month (<c>yyyyMM</c>) and where it is read from, before its rows.</summary>
    public Action<int, MonthSource> OnMonth { get; set; }

    /// <summary>Where the rows of a month come from.</summary>
    public enum MonthSource
    {
        /// <summary>The archive only, it is complete for the month.</summary>
        Archive,
        /// <summary>The archive, then Scylla for rows the archive lacks.</summary>
        ArchiveAndScylla,
        /// <summary>MariaDB only, the month is still open or has no archive.</summary>
        MariaDb,
    }

    /// <summary>Auctions of <paramref name="tag"/> ending after <paramref name="start"/> and at or before <paramref name="end"/>, newest month first. A null sold filter includes both outcomes.</summary>
    public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime start, DateTime end, bool? sold = true, [EnumeratorCancellation] CancellationToken ct = default)
    {
        // (start, end] as half open [start + 1 tick, end + 1 tick), which the stores read
        start = AsUtc(start).AddTicks(1);
        end = AsUtc(end).AddTicks(1);
        if (end <= start)
            yield break;
        var (firstStart, _) = ArchiveMonths.MonthRange(FirstMonth);
        if (end <= firstStart)
            yield break;
        if (start < firstStart)
            start = firstStart;

        var newestClosed = ArchiveMonths.NewestClosed(UtcNow());
        var oldest = ArchiveMonths.MonthOf(start);
        var archived = archive != null && oldest <= newestClosed
            ? await archive.ArchivedMonthsAsync(tag, ct).ConfigureAwait(false)
            : null;

        // end is exclusive: an end exactly at a month start does not touch that month
        var month = ArchiveMonths.MonthOf(end.AddTicks(-1));
        while (month >= oldest)
        {
            ct.ThrowIfCancellationRequested();
            var (monthStart, monthEnd) = ArchiveMonths.MonthRange(month);
            var from = start > monthStart ? start : monthStart;
            var to = end < monthEnd ? end : monthEnd;
            var source = MonthSource.MariaDb;
            if (month <= newestClosed && archived != null && archived.TryGetValue(month, out var complete))
                source = complete ? MonthSource.Archive : MonthSource.ArchiveAndScylla;
            // Scylla has pre-sale snapshots with obsolete end dates. Only the completed archive resolves them.
            if (source == MonthSource.ArchiveAndScylla && (scylla == null || sold != true))
                throw new CoflnetException("archive_incomplete", $"The auctions of {monthStart:yyyy-MM} are not completely archived yet, please try a different time range");
            OnMonth?.Invoke(month, source);
            if (source == MonthSource.MariaDb)
            {
                await foreach (var row in live.ReadEndedAsync(tag, from, to, sold, ct).WithCancellation(ct).ConfigureAwait(false))
                    yield return row;
            }
            else
            {
                // uuids of the month's archived rows, only needed while Scylla may add rows (one month, at most a few 100k)
                var seen = source == MonthSource.ArchiveAndScylla ? new HashSet<string>(StringComparer.Ordinal) : null;
                await foreach (var row in archive.ReadEndedAsync(tag, month, from, to, sold, ct).WithCancellation(ct).ConfigureAwait(false))
                {
                    seen?.Add(NormalizeUuid(row.Uuid));
                    yield return row;
                }
                if (seen != null)
                    await foreach (var row in scylla.ReadEndedAsync(tag, from, to, sold, ct).WithCancellation(ct).ConfigureAwait(false))
                        if (!seen.Contains(NormalizeUuid(row.Uuid)))
                            yield return row;
            }
            month = ArchiveMonths.Previous(month);
        }
    }

    private static string NormalizeUuid(string uuid) => ArchivedAuctionQuery.NormalizeUuid(uuid) ?? string.Empty;

    private static DateTime AsUtc(DateTime value) => value.Kind switch
    {
        DateTimeKind.Utc => value,
        DateTimeKind.Local => value.ToUniversalTime(),
        _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
    };
}

/// <summary><see cref="IExportArchive"/> over the core <see cref="ArchivedAuctionReader"/>.</summary>
public class ReaderExportArchive : IExportArchive
{
    private readonly ArchivedAuctionReader reader;
    private readonly Func<CancellationToken, Task<HashSet<int>>> scyllaMergedMonths;
    private readonly int sweepOldest;
    private readonly int sweepNewest;

    /// <param name="reader">The core reader.</param>
    /// <param name="sweep">The months the Scylla sweep (phase 2) covers; only there can Scylla hold rows the archive lacks.
    /// Default: <see cref="ScyllaArchiveOptions"/> defaults.</param>
    /// <param name="scyllaMergedMonths">Months (<c>yyyyMM</c>) whose sentinel has <c>scylla_at</c>; default: read from <c>archived_months</c>.</param>
    public ReaderExportArchive(ArchivedAuctionReader reader, ScyllaArchiveOptions sweep = null, Func<CancellationToken, Task<HashSet<int>>> scyllaMergedMonths = null)
    {
        this.reader = reader ?? throw new ArgumentNullException(nameof(reader));
        sweep ??= new ScyllaArchiveOptions();
        sweepOldest = sweep.OldestMonth;
        sweepNewest = sweep.NewestMonth;
        this.scyllaMergedMonths = scyllaMergedMonths ?? ReadScyllaMergedMonthsAsync;
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyDictionary<int, bool>> ArchivedMonthsAsync(string tag, CancellationToken ct)
    {
        var months = await reader.GetMonthsAsync(tag, ct).ConfigureAwait(false);
        var archived = months.Where(m => m.Parts > 0).ToList();
        if (archived.Count == 0)
            return new Dictionary<int, bool>();
        if (!archived.Any(m => NeedsScyllaMerge(m.Month, m.Source)))
            return archived.ToDictionary(m => m.Month, _ => true);
        var merged = await scyllaMergedMonths(ct).ConfigureAwait(false) ?? new HashSet<int>();
        return archived.ToDictionary(m => m.Month, m => !NeedsScyllaMerge(m.Month, m.Source) || merged.Contains(m.Month));
    }

    /// <summary>
    /// Whether Scylla may hold rows of the tag-month that the archive lacks: only a month of the sweep's range whose parts came from
    /// MariaDB alone, until SkyIndexer sets <c>scylla_at</c>. Outside the range MariaDB has every auction, so the archive is complete.
    /// </summary>
    private bool NeedsScyllaMerge(int month, string source)
        => month >= sweepOldest && month <= sweepNewest && !IsScyllaSource(source);

    /// <summary>A tag-month whose parts already came from Scylla had its Scylla rows merged.</summary>
    internal static bool IsScyllaSource(string source)
        => source == ArchivedAuctionBlock.SourceScylla || source == ArchivedAuctionBlock.SourceMerged;

    private static async Task<HashSet<int>> ReadScyllaMergedMonthsAsync(CancellationToken ct)
    {
        using var db = new ArchiveContext();
        var indexes = await db.ArchivedMonths.AsNoTracking().Where(m => m.TagId == 0 && m.ScyllaAt != null).Select(m => m.Month)
            .ToListAsync(ct).ConfigureAwait(false);
        return indexes.Select(i => ArchiveMonths.FromIndex(i)).ToHashSet();
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, int month, DateTime from, DateTime to, bool? sold, [EnumeratorCancellation] CancellationToken ct)
    {
        var query = new ArchivedAuctionQuery { EndFrom = from, EndTo = to, Sold = sold, Descending = true };
        await foreach (var auction in reader.ReadMonthAsync(tag, month, query, ct).ConfigureAwait(false))
            yield return ToFilterable(auction);
    }

    /// <summary>
    /// The archived row with its flattened nbt set from <see cref="ArchivedAuction.NbtStrings"/>, which is what item filters and the
    /// <c>itemUid</c> column read (Scylla rows carry it as <c>nbtlookup</c>, MariaDB rows only as item bytes).
    /// </summary>
    public static SaveAuction ToFilterable(ArchivedAuction auction)
        => ArchiveReadService.ToSaveAuction(auction);
}

/// <summary>Reads unarchived export rows from MariaDB in bounded pages, and the auctions of a player.</summary>
public class MariaDbExportLive : IMariaDbAuctions
{
    private const int PageSize = 1000;
    /// <summary>Most auctions of a player that are read at once.</summary>
    internal const int MaxPlayerAuctions = 1000;
    private readonly IServiceScopeFactory scopeFactory;

    public MariaDbExportLive(IServiceScopeFactory scopeFactory)
    {
        this.scopeFactory = scopeFactory;
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime from, DateTime to, bool? sold, [EnumeratorCancellation] CancellationToken ct)
    {
        var bounds = ReadBounds(from, to, DateTime.UtcNow);
        if (bounds == null)
            yield break;
        (from, var upper) = bounds.Value;

        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<HypixelContext>();
        var items = scope.ServiceProvider.GetRequiredService<ItemDetails>();
        var ended = EndedQuery(db.Auctions, items, tag, from, upper, sold);
        var pageQuery = ended;
        while (true)
        {
            var page = await pageQuery.OrderByDescending(a => a.End).ThenByDescending(a => a.Id).Take(PageSize)
                .WithAuctionDetails().AsSplitQuery().ToListAsync(ct);
            foreach (var row in page)
            {
                ct.ThrowIfCancellationRequested();
                yield return ToExportRow(row);
            }
            if (page.Count < PageSize)
                yield break;
            var lastEnd = page[^1].End;
            var lastId = page[^1].Id;
            // the End bound on its own keeps the (ItemId, End) index range tight for every page
            pageQuery = ended.Where(a => a.End <= lastEnd && (a.End < lastEnd || a.Id < lastId));
        }
    }

    internal static IQueryable<SaveAuction> EndedQuery(IQueryable<SaveAuction> auctions, ItemDetails items, string tag, DateTime from, DateTime upper, bool? sold)
    {
        // SkyIndexer assigns ItemId through SkyItems. Check the row tag too because several tags can share an ID.
        var itemId = items.GetItemIdForTag(tag);
        var ended = auctions.AsNoTracking().Where(a => a.ItemId == itemId && a.Tag == tag && a.End >= from && a.End <= upper);
        return sold.HasValue ? ended.Where(a => (a.HighestBidAmount > 0) == sold.Value) : ended;
    }

    /// <inheritdoc/>
    public async Task<List<SaveAuction>> ReadPlayerAsync(Guid player, DateTime before, int amount)
    {
        if (amount <= 0 || PlayerOptOut.IsOptedOut(player))
            return new List<SaveAuction>();
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<HypixelContext>();
        var uuid = player.ToString("N");
        var sellerId = await db.Players.AsNoTracking().Where(p => p.UuId == uuid).Select(p => p.Id).FirstOrDefaultAsync();
        if (sellerId == 0)
            return new List<SaveAuction>();
        return ToPlayerRows(await PlayerQuery(db.Auctions, sellerId, before, amount).WithAuctionDetails().AsSplitQuery().ToListAsync());
    }

    /// <summary>Order before limiting so an older listing that ended later is not skipped by the next page.</summary>
    internal static IQueryable<SaveAuction> PlayerQuery(IQueryable<SaveAuction> auctions, int sellerId, DateTime before, int amount)
        => auctions.AsNoTracking().Where(a => a.SellerId == sellerId && a.End < before)
            .OrderByDescending(a => a.End).ThenByDescending(a => a.Id).Take(Math.Min(amount, MaxPlayerAuctions));

    /// <summary>Loaded rows as they are returned: opted-out players masked, times marked as UTC, newest first.</summary>
    internal static List<SaveAuction> ToPlayerRows(IEnumerable<SaveAuction> rows)
        => rows.Select(ToExportRow).Select(WithUtcTimes).OrderByDescending(a => a.End).ToList();

    /// <summary>MariaDB returns UTC times without a kind, which would be serialized without the Z that Scylla and archive rows have.</summary>
    private static SaveAuction WithUtcTimes(SaveAuction row)
    {
        row.Start = DateTime.SpecifyKind(row.Start, DateTimeKind.Utc);
        row.End = DateTime.SpecifyKind(row.End, DateTimeKind.Utc);
        row.ItemCreatedAt = DateTime.SpecifyKind(row.ItemCreatedAt, DateTimeKind.Utc);
        foreach (var bid in row.Bids)
            bid.Timestamp = DateTime.SpecifyKind(bid.Timestamp, DateTimeKind.Utc);
        return row;
    }

    /// <summary>
    /// The inclusive MariaDB range of [<paramref name="from"/>, <paramref name="to"/>), null when it is empty. MariaDB also holds running
    /// auctions that already have a bid, so nothing ending after <paramref name="now"/> is read.
    /// MariaDB stores microseconds, and the export moves its boundaries by a single tick to keep (start, end].
    /// </summary>
    internal static (DateTime From, DateTime Upper)? ReadBounds(DateTime from, DateTime to, DateTime now)
    {
        if (to > now)
            to = now;
        if (to <= from)
            return null;
        var upper = to.AddTicks(-1);
        upper = upper.AddTicks(-upper.Ticks % 10);
        from = from.AddTicks((10 - from.Ticks % 10) % 10);
        return from > upper ? null : (from, upper);
    }

    internal static SaveAuction ToExportRow(SaveAuction row)
    {
        PlayerOptOut.Mask(row);
        row.FlatenedNBT ??= new Dictionary<string, string>();
        return row;
    }
}

/// <summary><see cref="IExportLive"/> over Scylla (<see cref="QueryService.GetSoldFromScylla"/>).</summary>
public class ScyllaExportLive : IExportLive
{
    private readonly QueryService queryService;

    public ScyllaExportLive(QueryService queryService)
    {
        this.queryService = queryService;
    }

    /// <inheritdoc/>
    public IAsyncEnumerable<SaveAuction> ReadEndedAsync(string tag, DateTime from, DateTime to, bool? sold, CancellationToken ct)
        => queryService.GetSoldFromScylla(tag, from, to, ct);
}
