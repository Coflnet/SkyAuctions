using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Core;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Writes the rows of an export as CSV (comma separated, quoted when needed, quotes doubled) while they are read.
/// Rows are expected newest first, so with <see cref="UniqueItems"/> the first row of an item uid is its last sale.
/// </summary>
public class ExportCsvWriter
{
    /// <summary>The columns written when a job names none.</summary>
    public static readonly IReadOnlyList<string> DefaultColumns = new[]
    {
        "uuid", "itemTag", "itemName", "highestBidAmount", "bin", "startedAt", "endedAt", "sellerUuid", "highestBidderUuid", "itemUid",
    };

    /// <summary>Name of the column preset for full auctions (like the bazaar's full order book): every column below.</summary>
    public const string FullPreset = "full";

    /// <summary>
    /// The columns of a full auction export: the default ones plus every bid, enchantments, the flattened nbt and the raw item bytes.
    /// Lists inside a field are <c>;</c> separated: bids as <c>bidderUuid:amount:timestamp</c>, enchantments as <c>name:level</c>,
    /// nbt as <c>key=value</c> sorted by key; itemBytes is the base64 of the item's gzipped nbt.
    /// </summary>
    public static readonly IReadOnlyList<string> FullColumns = new[]
    {
        "uuid", "itemTag", "itemName", "tier", "category", "reforge", "count", "bin", "startingBid", "highestBidAmount", "startedAt", "endedAt",
        "itemCreatedAt", "sellerUuid", "profileId", "coop", "highestBidderUuid", "bids", "enchantments", "itemUid", "nbt", "itemBytes",
    };

    private static readonly Dictionary<string, Func<SaveAuction, string>> Mapping = new(StringComparer.OrdinalIgnoreCase)
    {
        { "uuid", a => a.Uuid ?? string.Empty },
        { "itemTag", a => a.Tag ?? string.Empty },
        { "itemName", a => a.ItemName ?? string.Empty },
        { "sold", a => (a.HighestBidAmount > 0).ToString() },
        { "highestBidAmount", a => a.HighestBidAmount.ToString(System.Globalization.CultureInfo.InvariantCulture) },
        { "bin", a => a.Bin.ToString() },
        { "endedAt", a => AsUtc(a.End).ToString("O") },
        { "startedAt", a => AsUtc(a.Start).ToString("O") },
        { "sellerUuid", a => a.AuctioneerId ?? string.Empty },
        { "highestBidderUuid", a => a.Bids?.OrderByDescending(b => b.Amount).FirstOrDefault()?.Bidder ?? string.Empty },
        { "itemUid", a => ItemUid(a) ?? string.Empty },
        { "tier", a => a.Tier.ToString() },
        { "category", a => a.Category.ToString() },
        { "reforge", a => a.Reforge.ToString() },
        { "count", a => a.Count.ToString(System.Globalization.CultureInfo.InvariantCulture) },
        { "startingBid", a => a.StartingBid.ToString(System.Globalization.CultureInfo.InvariantCulture) },
        { "itemCreatedAt", a => a.ItemCreatedAt == default ? string.Empty : AsUtc(a.ItemCreatedAt).ToString("O") },
        { "profileId", a => a.ProfileId ?? string.Empty },
        { "coop", a => string.Join(';', a.Coop ?? new List<string>()) },
        { "bids", a => string.Join(';', (a.Bids ?? new List<SaveBids>()).OrderBy(b => b.Timestamp)
            .Select(b => $"{b.Bidder}:{b.Amount.ToString(System.Globalization.CultureInfo.InvariantCulture)}:{AsUtc(b.Timestamp):O}")) },
        { "enchantments", a => string.Join(';', (a.Enchantments ?? new List<Enchantment>()).Select(e => $"{e.Type}:{e.Level}")) },
        { "nbt", a => string.Join(';', (a.FlatenedNBT ?? new Dictionary<string, string>()).OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => kv.Key + "=" + kv.Value)) },
        { "itemBytes", a => a.NbtData?.data is { Length: > 0 } bytes ? Convert.ToBase64String(bytes) : string.Empty },
    };

    private readonly List<(string Name, Func<SaveAuction, string> Value)> columns;

    /// <summary>Rows have to match this, null: every row.</summary>
    public Func<SaveAuction, bool> Filter { get; init; }

    /// <summary>Only rows sold by or bid on by one of these player uuids (lower case, without dashes); empty: every row.</summary>
    public IReadOnlySet<string> Users { get; init; } = new HashSet<string>();

    /// <summary>
    /// Only the first (newest) row of each item uid among the rows that match <see cref="Filter"/> and <see cref="Users"/>, i.e. the last
    /// matching sale; rows without a uid are all kept.
    /// </summary>
    public bool UniqueItems { get; init; }

    /// <summary>Checked every this many rows read, to stop a cancelled export early.</summary>
    public int CancellationCheckInterval { get; init; } = 1000;

    /// <param name="columnNames">Columns in order; null or empty: <see cref="DefaultColumns"/>. An unknown name throws <c>invalid_column</c>.</param>
    /// <param name="includeUnsold">Include the outcome and asking price in presets that can contain unsold listings.</param>
    public ExportCsvWriter(IReadOnlyList<string> columnNames = null, bool includeUnsold = false)
    {
        var names = Resolve(columnNames);
        if (includeUnsold && names == DefaultColumns)
            names = [.. DefaultColumns, "startingBid", "sold"];
        if (includeUnsold && names == FullColumns)
            names = [.. FullColumns, "sold"];
        columns = new List<(string, Func<SaveAuction, string>)>();
        foreach (var name in names)
        {
            if (!Mapping.TryGetValue(name, out var selector))
                throw new CoflnetException("invalid_column", $"Invalid column {name}");
            columns.Add((name, selector));
        }
    }

    /// <summary>The column names a job asks for: <see cref="DefaultColumns"/> for none, <see cref="FullColumns"/> for the <see cref="FullPreset"/>.</summary>
    public static IReadOnlyList<string> Resolve(IReadOnlyList<string> columnNames)
    {
        if (columnNames == null || columnNames.Count == 0)
            return DefaultColumns;
        if (IsFull(columnNames))
            return FullColumns;
        return columnNames;
    }

    /// <summary>True for the <see cref="FullPreset"/>.</summary>
    public static bool IsFull(IReadOnlyList<string> columnNames)
        => columnNames != null && columnNames.Count == 1 && string.Equals(columnNames[0]?.Trim(), FullPreset, StringComparison.OrdinalIgnoreCase);

    /// <summary>Header and matching rows; returns the number of rows written (without the header).</summary>
    public async Task<int> WriteAsync(IAsyncEnumerable<SaveAuction> rows, TextWriter writer, CancellationToken ct = default)
    {
        await writer.WriteAsync(Line(columns.Select(c => c.Name))).ConfigureAwait(false);
        // uids are 12 hex digits, kept as numbers: a 7 year export of a busy item has millions of them
        var seenUids = UniqueItems ? new HashSet<long>() : null;
        var seenOtherUids = UniqueItems ? new HashSet<string>(StringComparer.OrdinalIgnoreCase) : null;
        var written = 0;
        var read = 0;
        await foreach (var auction in rows.WithCancellation(ct).ConfigureAwait(false))
        {
            if (++read % CancellationCheckInterval == 0)
                ct.ThrowIfCancellationRequested();
            if (Users.Count > 0 && !MatchesUser(auction, Users))
                continue;
            if (Filter != null && !Filter(auction))
                continue;
            if (seenUids != null)
            {
                var uid = ItemUid(auction);
                if (!string.IsNullOrEmpty(uid))
                {
                    var isNew = uid.Length <= 15 && long.TryParse(uid, System.Globalization.NumberStyles.AllowHexSpecifier, null, out var number)
                        ? seenUids.Add(number)
                        : seenOtherUids.Add(uid);
                    if (!isNew)
                        continue;
                }
            }
            await writer.WriteAsync(Line(columns.Select(c => c.Value(auction)))).ConfigureAwait(false);
            written++;
        }
        await writer.FlushAsync(ct).ConfigureAwait(false);
        return written;
    }

    /// <summary>The <c>uid</c> of the item (the last 12 hex digits of its uuid) as the flattened nbt has it, null when it has none.</summary>
    public static string ItemUid(SaveAuction auction)
    {
        var nbt = auction.FlatenedNBT;
        return nbt != null && nbt.TryGetValue("uid", out var uid) ? uid : null;
    }

    /// <summary>One CSV record with its line break.</summary>
    public static string Line(IEnumerable<string> fields) => string.Join(',', fields.Select(Escape)) + "\n";

    /// <summary>A field quoted when it contains a comma, quote or line break (quotes doubled); null is empty.</summary>
    public static string Escape(string value)
    {
        value ??= string.Empty;
        if (value.IndexOfAny(new[] { ',', '"', '\n', '\r' }) < 0)
            return value;
        return "\"" + value.Replace("\"", "\"\"") + "\"";
    }

    private static bool MatchesUser(SaveAuction auction, IReadOnlySet<string> users)
    {
        if (!string.IsNullOrWhiteSpace(auction.AuctioneerId) && users.Contains(Normalize(auction.AuctioneerId)))
            return true;
        foreach (var bid in auction.Bids ?? new List<SaveBids>())
            if (!string.IsNullOrWhiteSpace(bid.Bidder) && users.Contains(Normalize(bid.Bidder)))
                return true;
        return false;
    }

    /// <summary>Player uuid as compared by the user filter: trimmed, lower case, without dashes.</summary>
    public static string Normalize(string uuid) => uuid.Trim().Replace("-", "").ToLowerInvariant();

    private static DateTime AsUtc(DateTime value) => value.Kind == DateTimeKind.Unspecified ? DateTime.SpecifyKind(value, DateTimeKind.Utc) : value.ToUniversalTime();
}
