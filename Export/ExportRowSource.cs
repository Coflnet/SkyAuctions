using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Archive;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>The auction archive v2 as an export reads it.</summary>
public interface IExportArchive
{
    /// <summary>The archived months (<c>yyyyMM</c>) of a tag; empty when the tag has none.</summary>
    Task<IReadOnlyCollection<int>> ArchivedMonthsAsync(string tag, CancellationToken ct);

    /// <summary>Sold auctions of an archived month that ended in [<paramref name="from"/>, <paramref name="to"/>), newest first.</summary>
    IAsyncEnumerable<SaveAuction> ReadSoldAsync(string tag, int month, DateTime from, DateTime to, CancellationToken ct);
}

/// <summary>The live store (Scylla) for the months the archive does not have yet.</summary>
public interface IExportLive
{
    /// <summary>Sold auctions that ended in [<paramref name="from"/>, <paramref name="to"/>), newest first.</summary>
    IAsyncEnumerable<SaveAuction> ReadSoldAsync(string tag, DateTime from, DateTime to, CancellationToken ct);
}

/// <summary>
/// The sold auctions of an export, newest first, one month at a time: a month the archive v2 has is read from the archive only,
/// any other month from Scylla. A failing read fails the export instead of leaving a month out.
/// </summary>
public class ExportRowSource
{
    /// <summary>No auction data exists before this month, earlier dates are not read.</summary>
    public const int FirstMonth = ArchiveMonths.IndexEpochMonth;

    private readonly IExportArchive archive;
    private readonly IExportLive live;

    /// <param name="archive">Null when the archive is not configured: then every month is read from Scylla.</param>
    /// <param name="live">The live store.</param>
    public ExportRowSource(IExportArchive archive, IExportLive live)
    {
        this.archive = archive;
        this.live = live ?? throw new ArgumentNullException(nameof(live));
    }

    /// <summary>Called with the month (<c>yyyyMM</c>) and whether it is read from the archive, before its rows.</summary>
    public Action<int, bool> OnMonth { get; set; }

    /// <summary>Sold auctions of <paramref name="tag"/> that ended in [<paramref name="start"/>, <paramref name="end"/>), newest month first.</summary>
    public async IAsyncEnumerable<SaveAuction> ReadSoldAsync(string tag, DateTime start, DateTime end, [EnumeratorCancellation] CancellationToken ct = default)
    {
        start = AsUtc(start);
        end = AsUtc(end);
        if (end <= start)
            yield break;
        var (firstStart, _) = ArchiveMonths.MonthRange(FirstMonth);
        if (end <= firstStart)
            yield break;
        if (start < firstStart)
            start = firstStart;

        var archived = archive == null
            ? new HashSet<int>()
            : new HashSet<int>(await archive.ArchivedMonthsAsync(tag, ct).ConfigureAwait(false) ?? Array.Empty<int>());

        // end is exclusive: an end exactly at a month start does not touch that month
        var month = ArchiveMonths.MonthOf(end.AddTicks(-1));
        var oldest = ArchiveMonths.MonthOf(start);
        while (month >= oldest)
        {
            ct.ThrowIfCancellationRequested();
            var (monthStart, monthEnd) = ArchiveMonths.MonthRange(month);
            var from = start > monthStart ? start : monthStart;
            var to = end < monthEnd ? end : monthEnd;
            var fromArchive = archived.Contains(month);
            OnMonth?.Invoke(month, fromArchive);
            var rows = fromArchive
                ? archive.ReadSoldAsync(tag, month, from, to, ct)
                : live.ReadSoldAsync(tag, from, to, ct);
            await foreach (var row in rows.WithCancellation(ct).ConfigureAwait(false))
                yield return row;
            month = ArchiveMonths.Previous(month);
        }
    }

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

    public ReaderExportArchive(ArchivedAuctionReader reader)
    {
        this.reader = reader ?? throw new ArgumentNullException(nameof(reader));
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyCollection<int>> ArchivedMonthsAsync(string tag, CancellationToken ct)
    {
        var months = await reader.GetMonthsAsync(tag, ct).ConfigureAwait(false);
        return months.Where(m => m.Parts > 0).Select(m => m.Month).ToList();
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<SaveAuction> ReadSoldAsync(string tag, int month, DateTime from, DateTime to, [EnumeratorCancellation] CancellationToken ct)
    {
        var query = new ArchivedAuctionQuery { EndFrom = from, EndTo = to, Sold = true, Descending = true };
        await foreach (var auction in reader.ReadMonthAsync(tag, month, query, ct).ConfigureAwait(false))
            yield return ToFilterable(auction);
    }

    /// <summary>
    /// The archived row with its flattened nbt set from <see cref="ArchivedAuction.NbtStrings"/>, which is what item filters and the
    /// <c>itemUid</c> column read (Scylla rows carry it as <c>nbtlookup</c>, MariaDB rows only as item bytes).
    /// </summary>
    public static SaveAuction ToFilterable(ArchivedAuction auction)
    {
        var row = auction.Row;
        var nbt = auction.NbtStrings;
        row.FlatenedNBT = nbt as Dictionary<string, string> ?? nbt.ToDictionary(kv => kv.Key, kv => kv.Value);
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
    public IAsyncEnumerable<SaveAuction> ReadSoldAsync(string tag, DateTime from, DateTime to, CancellationToken ct)
        => queryService.GetSoldFromScylla(tag, from, to, ct);
}
