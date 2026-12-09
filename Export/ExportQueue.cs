using System;
using System.Collections.Generic;
using System.Linq;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Waiting exports, taken one at a time and fairly between users: the next job belongs to the user whose last export started longest ago
/// (users without one first), and within a user the oldest request goes first. So one user's long exports can not hold everyone else back
/// for more than the export that is running. Thread safe.
/// </summary>
public class ExportQueue
{
    private readonly object sync = new();
    private readonly Dictionary<Guid, (string User, DateTime RequestedAt)> waiting = new();
    private readonly Dictionary<string, long> lastStarted = new(StringComparer.Ordinal);
    private long sequence;

    /// <summary>Number of waiting jobs.</summary>
    public int Count
    {
        get { lock (sync) return waiting.Count; }
    }

    /// <summary>Adds a job; adding a waiting job again changes nothing.</summary>
    public void Add(Guid jobId, string user, DateTime requestedAt)
    {
        lock (sync)
            waiting.TryAdd(jobId, (user ?? string.Empty, requestedAt));
    }

    /// <summary>True when the job waits.</summary>
    public bool Contains(Guid jobId)
    {
        lock (sync) return waiting.ContainsKey(jobId);
    }

    /// <summary>Drops a waiting job, e.g. when it was aborted.</summary>
    public void Remove(Guid jobId)
    {
        lock (sync)
            waiting.Remove(jobId);
    }

    /// <summary>Takes the next job and records its user as started now.</summary>
    public bool TryTake(out Guid jobId)
    {
        lock (sync)
        {
            jobId = default;
            if (waiting.Count == 0)
                return false;
            var next = waiting
                .OrderBy(j => lastStarted.TryGetValue(j.Value.User, out var started) ? started : long.MinValue)
                .ThenBy(j => j.Value.RequestedAt)
                .ThenBy(j => j.Key)
                .First();
            waiting.Remove(next.Key);
            lastStarted[next.Value.User] = ++sequence;
            jobId = next.Key;
            return true;
        }
    }
}
