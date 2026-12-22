using System;
using System.Collections.Generic;
using MessagePack;

namespace Coflnet.Sky.Auctions.Archive;

/// <summary>
/// Partitions of <c>weekly_auctions_2</c> the partition scan found but neither the sweep nor the audit covers (R2 meta object
/// <see cref="Key"/>): evidence that has to be looked at before the table is dropped. It is saved every few token ranges and holds
/// exactly the ranges before <see cref="NextRange"/>, so a resumed scan continues from it without a gap or a double count.
/// </summary>
[MessagePackObject]
public class ScyllaOutOfScopePartitions
{
    /// <summary>Meta key of the object.</summary>
    public const string Key = "scylla_partitions_out_of_scope.msgpack.br";
    /// <summary>Partitions listed at most (bounds memory and object size); <see cref="Counts"/> stays complete beyond it.</summary>
    public const int MaxListed = 500_000;
    /// <summary>The partition tag is empty.</summary>
    public const string EmptyTag = "empty_tag";
    /// <summary>The partition ends before the oldest month.</summary>
    public const string BeforeRange = "before_range";
    /// <summary>The partition starts after the newest month.</summary>
    public const string AfterRange = "after_range";
    /// <summary>Every reason.</summary>
    public static readonly string[] Reasons = { EmptyTag, BeforeRange, AfterRange };

    /// <summary>UTC start of the scan.</summary>
    [Key(0)] public DateTime StartedAt { get; set; }
    /// <summary>Oldest month in scope.</summary>
    [Key(1)] public int OldestMonth { get; set; }
    /// <summary>Newest month in scope.</summary>
    [Key(2)] public int NewestMonth { get; set; }
    /// <summary>Consistency level of the scan.</summary>
    [Key(3)] public string Consistency { get; set; }
    /// <summary>Token ranges of the scan.</summary>
    [Key(4)] public int RangeCount { get; set; }
    /// <summary>First token range that is not in this object; equal to <see cref="RangeCount"/> once the scan is complete.</summary>
    [Key(5)] public int NextRange { get; set; }
    /// <summary>Partitions per reason (all of them, also when the list is truncated).</summary>
    [Key(6)] public Dictionary<string, long> Counts { get; set; } = new();
    /// <summary>The partitions.</summary>
    [Key(7)] public List<(string Tag, short TimeKey, string Reason)> Partitions { get; set; } = new();
    /// <summary>True when more than <see cref="MaxListed"/> partitions were found and the rest is only counted.</summary>
    [Key(8)] public bool Truncated { get; set; }

    /// <summary>An empty object for a scan that starts at the first range.</summary>
    public static ScyllaOutOfScopePartitions Start(ScyllaArchiveOptions options, int rangeCount) => new()
    {
        StartedAt = DateTime.UtcNow,
        OldestMonth = options.OldestMonth,
        NewestMonth = options.NewestMonth,
        Consistency = options.ScanConsistency.ToString(),
        RangeCount = rangeCount,
    };

    /// <summary>Why the sweep leaves a partition out, null when it is in scope.</summary>
    public static string ReasonFor(string tag, short timeKey, ScyllaArchiveOptions options)
    {
        if (string.IsNullOrEmpty(tag))
            return EmptyTag;
        if (ScyllaArchiveRows.OverlapsMonths(tag, timeKey, options.OldestMonth, options.NewestMonth))
            return null;
        return ScyllaArchiveRows.PartitionRange(tag, timeKey).Start < Coflnet.Sky.Core.Archive.ArchiveMonths.MonthRange(options.OldestMonth).start ? BeforeRange : AfterRange;
    }

    /// <summary>True when this object belongs to the scan that saved <paramref name="progress"/> as its next range.</summary>
    public bool BelongsTo(ScyllaArchiveOptions options, int rangeCount, int progress)
        => OldestMonth == options.OldestMonth && NewestMonth == options.NewestMonth && Consistency == options.ScanConsistency.ToString()
            && RangeCount == rangeCount && NextRange <= progress;

    /// <summary>Record one partition.</summary>
    public void Add(string tag, short timeKey, string reason)
    {
        Counts[reason] = Counts.GetValueOrDefault(reason) + 1;
        if (Partitions.Count < MaxListed)
            Partitions.Add((tag ?? "", timeKey, reason));
        else
            Truncated = true;
    }
}
