using System;
using System.Globalization;
using System.Linq;
using System.Text;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Where finished exports are stored and how long they can be downloaded.
/// A file is kept for <see cref="Duration"/> after the export finished; its download link is signed on every read for the time that is left,
/// so no long-lived link is stored. Keys carry the day the export started and the job id, never the user's email.
/// </summary>
public static class ExportRetention
{
    /// <summary>How long a finished export can be downloaded. Also the longest a presigned S3 (SigV4) url may be valid.</summary>
    public static readonly TimeSpan Duration = TimeSpan.FromDays(7);

    /// <summary>Files are deleted once their key day is this far in the past: <see cref="Duration"/> plus slack for exports that ran long.</summary>
    public static readonly TimeSpan DeleteAfter = TimeSpan.FromDays(9);

    /// <summary>Common prefix of every export file.</summary>
    public const string Prefix = "exports/";

    /// <summary>Key of the file of a job started at <paramref name="startedAt"/>: <c>exports/yyyy-MM-dd/{jobId:N}.csv</c>.</summary>
    public static string Key(Guid jobId, DateTime startedAt)
        => $"{Prefix}{startedAt.ToUniversalTime():yyyy-MM-dd}/{jobId:N}.csv";

    /// <summary>When the download of a job that finished at <paramref name="completedAt"/> stops working.</summary>
    public static DateTime ExpiresAt(DateTime completedAt) => DateTime.SpecifyKind(completedAt, DateTimeKind.Utc).Add(Duration);

    /// <summary>
    /// Time a link signed at <paramref name="now"/> may stay valid, null when the file already expired.
    /// Never longer than <see cref="Duration"/>, the SigV4 limit.
    /// </summary>
    public static TimeSpan? RemainingAt(DateTime completedAt, DateTime now)
    {
        var left = ExpiresAt(completedAt) - now;
        if (left <= TimeSpan.Zero)
            return null;
        return left > Duration ? Duration : left;
    }

    /// <summary>
    /// The day in an export key: the first path segment that is a <c>yyyy-MM-dd</c> date. Covers the current keys and the older
    /// <c>exports/{email}/yyyy-MM-dd/...</c> ones. Null for any other key.
    /// </summary>
    public static DateTime? DayOf(string key)
    {
        if (key == null || !key.StartsWith(Prefix, StringComparison.Ordinal))
            return null;
        foreach (var segment in key.Substring(Prefix.Length).Split('/'))
        {
            if (DateTime.TryParseExact(segment, "yyyy-MM-dd", CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var day))
                return DateTime.SpecifyKind(day, DateTimeKind.Utc);
        }
        return null;
    }

    /// <summary>True when the file at <paramref name="key"/> is past retention at <paramref name="now"/> and may be deleted.</summary>
    public static bool IsDeletable(string key, DateTime now)
    {
        var day = DayOf(key);
        return day != null && day.Value.Add(DeleteAfter) < now;
    }

    /// <summary>File name offered to the browser: <c>TAG_yyyy-MM-dd_yyyy-MM-dd.csv</c> with anything but letters, digits, <c>_</c> and <c>-</c> removed from the tag.</summary>
    public static string FileName(string itemTag, DateTime start, DateTime end)
    {
        var tag = new string((itemTag ?? "export").Where(c => c < 128 && (char.IsLetterOrDigit(c) || c == '_' || c == '-')).ToArray());
        if (tag.Length == 0)
            tag = "export";
        return $"{tag}_{start.ToUniversalTime():yyyy-MM-dd}_{end.ToUniversalTime():yyyy-MM-dd}.csv";
    }

    /// <summary>Content-Disposition stored with the file, so the signed link downloads under <see cref="FileName"/>.</summary>
    public static string ContentDisposition(string fileName) => $"attachment; filename=\"{fileName}\"";
}
