using System;
using Cassandra;
using Coflnet.Sky.Core.Archive;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Coflnet.Sky.Auctions.Archive
{
    /// <summary>
    /// <c>ARCHIVE:*</c> settings of the Scylla archive sweep (phase 2), defaults as in appsettings.json.
    /// Months are <c>yyyyMM</c>, configured as <c>yyyy-MM</c>.
    /// </summary>
    public record ScyllaArchiveOptions
    {
        /// <summary>Hard ceiling of the part number: <c>archived_months.parts</c> is a tinyint unsigned part count (so at most 255 parts, 0-254).</summary>
        public const int HighestStorablePart = byte.MaxValue - 1;

        public bool Enabled { get; init; }
        public int StartDelaySeconds { get; init; } = 600;
        /// <summary>Oldest month swept (SkyBlock auctions start in 2019-06; Scylla holds rows from 2019-07).</summary>
        public int OldestMonth { get; init; } = 201907;
        /// <summary>Newest month swept, unless <see cref="ForSweep"/> extends it; the sweep never goes past it.</summary>
        public int NewestMonth { get; init; } = 202103;
        public int PageSize { get; init; } = 500;
        public int PagePauseMs { get; init; } = 100;
        public int PartitionPauseMs { get; init; } = 500;
        public int TagPauseMs { get; init; } = 1000;
        public int MonthPauseMs { get; init; } = 60000;
        public int IdlePauseMinutes { get; init; } = 60;
        /// <summary>Pause after a pass that ended waiting for SkyIndexer to import the previous month (pipeline gate).</summary>
        public int ImportWaitMinutes { get; init; } = 5;
        public int MaxRowsPerPart { get; init; } = 50000;
        /// <summary>Highest part number a tag-month may use (clamped to <see cref="HighestStorablePart"/>).</summary>
        public int MaxPart { get; init; } = 255;
        /// <summary>Retries of one Scylla page after its first failure (backoff 2 s, 4 s, 8 s, ...), resuming from the same paging state.</summary>
        public int PageRetries { get; init; } = 3;
        public int CircuitBreakerFailures { get; init; } = 5;
        public int CircuitBreakerPauseMinutes { get; init; } = 10;
        public int PartitionListMaxAgeDays { get; init; } = 30;
        /// <summary>Token ranges the <c>SELECT DISTINCT tag, timekey</c> partition scan is split into (one full scan times out).</summary>
        public int PartitionScanRanges { get; init; } = 4096;
        /// <summary>
        /// Consistency level of the partition scan. At LocalOne a partition that only another replica has is never listed, swept or audited; at ALL
        /// the scan (and with it the sweep) waits while a replica is down.
        /// </summary>
        public ConsistencyLevel ScanConsistency { get; init; } = ConsistencyLevel.LocalOne;
        /// <summary>Cross-check mismatches logged per tag-month (all are counted).</summary>
        public int CrosscheckLogLimit { get; init; } = 5;
        /// <summary>Redis of the progress markers; empty = <c>SETTINGS_REDIS_HOST</c> (see <see cref="ScyllaArchiveRedis.ResolveHost"/>).</summary>
        public string RedisHost { get; init; } = "";

        /// <summary>The part limit that is actually enforced.</summary>
        public int EffectiveMaxPart => Math.Clamp(MaxPart, 0, HighestStorablePart);

        /// <summary>
        /// The options of the sweep and the audit: <c>ARCHIVE:SWEEP_NEWEST_MONTH</c> (when set) replaces <see cref="NewestMonth"/>. <c>NEWEST_MONTH</c> alone also
        /// decides for which months an export reads Scylla next to the archive, so the sweep can go further without making exports depend on Scylla.
        /// A <c>SWEEP_NEWEST_MONTH</c> that is no month or before <see cref="OldestMonth"/> is reported to <paramref name="logger"/> and ignored.
        /// </summary>
        public static ScyllaArchiveOptions ForSweep(IConfiguration config, ILogger logger = null)
        {
            var options = From(config);
            var scan = config["ARCHIVE:SCAN_CONSISTENCY"];
            if (!string.IsNullOrWhiteSpace(scan) && !TryConsistency(scan, out _))
                logger?.LogError("ARCHIVE:SCAN_CONSISTENCY={Value} is no consistency level; the partition scan uses {Consistency}", scan, options.ScanConsistency);
            var configured = config["ARCHIVE:SWEEP_NEWEST_MONTH"];
            if (string.IsNullOrWhiteSpace(configured))
                return options;
            if (TryMonth(configured, out var newest) && newest >= options.OldestMonth)
                return options with { NewestMonth = newest };
            logger?.LogError("ARCHIVE:SWEEP_NEWEST_MONTH={Value} is not a yyyy-MM month from {Oldest} on; the sweep and the audit use NEWEST_MONTH {Newest}",
                configured, ArchiveMonths.Format(options.OldestMonth), ArchiveMonths.Format(options.NewestMonth));
            return options;
        }

        private static bool TryConsistency(string value, out ConsistencyLevel consistency)
            => Enum.TryParse(value, true, out consistency) && Enum.IsDefined(consistency);

        private static bool TryMonth(string value, out int month)
        {
            month = 0;
            try
            {
                month = ArchiveMonths.Parse(value);
                return true;
            }
            catch (Exception ex) when (ex is FormatException || ex is ArgumentOutOfRangeException)
            {
                return false;
            }
        }

        /// <summary>Read <c>ARCHIVE:*</c>; missing or invalid values fall back to the defaults.</summary>
        public static ScyllaArchiveOptions From(IConfiguration config)
        {
            var d = new ScyllaArchiveOptions();
            var s = config.GetSection("ARCHIVE");
            return new ScyllaArchiveOptions
            {
                Enabled = Bool(s["ENABLED"], false),
                StartDelaySeconds = Int(s["START_DELAY_SECONDS"], d.StartDelaySeconds),
                OldestMonth = Month(s["OLDEST_MONTH"], d.OldestMonth),
                NewestMonth = Month(s["NEWEST_MONTH"], d.NewestMonth),
                PageSize = Math.Max(1, Int(s["PAGE_SIZE"], d.PageSize)),
                PagePauseMs = Int(s["PAGE_PAUSE_MS"], d.PagePauseMs),
                PartitionPauseMs = Int(s["PARTITION_PAUSE_MS"], d.PartitionPauseMs),
                TagPauseMs = Int(s["TAG_PAUSE_MS"], d.TagPauseMs),
                MonthPauseMs = Int(s["MONTH_PAUSE_MS"], d.MonthPauseMs),
                IdlePauseMinutes = Math.Max(1, Int(s["IDLE_PAUSE_MINUTES"], d.IdlePauseMinutes)),
                ImportWaitMinutes = Math.Max(1, Int(s["IMPORT_WAIT_MINUTES"], d.ImportWaitMinutes)),
                MaxRowsPerPart = Math.Max(1, Int(s["MAX_ROWS_PER_PART"], d.MaxRowsPerPart)),
                MaxPart = Int(s["MAX_PART"], d.MaxPart),
                PageRetries = Math.Max(0, Int(s["PAGE_RETRIES"], d.PageRetries)),
                CircuitBreakerFailures = Math.Max(1, Int(s["CIRCUIT_BREAKER_FAILURES"], d.CircuitBreakerFailures)),
                CircuitBreakerPauseMinutes = Int(s["CIRCUIT_BREAKER_PAUSE_MINUTES"], d.CircuitBreakerPauseMinutes),
                PartitionListMaxAgeDays = Int(s["PARTITION_LIST_MAX_AGE_DAYS"], d.PartitionListMaxAgeDays),
                PartitionScanRanges = Math.Max(1, Int(s["PARTITION_SCAN_RANGES"], d.PartitionScanRanges)),
                ScanConsistency = TryConsistency(s["SCAN_CONSISTENCY"], out var scan) ? scan : d.ScanConsistency,
                CrosscheckLogLimit = Math.Max(0, Int(s["CROSSCHECK_LOG_LIMIT"], d.CrosscheckLogLimit)),
                RedisHost = s["REDIS_HOST"] ?? d.RedisHost,
            };
        }

        private static int Month(string value, int fallback) => string.IsNullOrWhiteSpace(value) ? fallback : ArchiveMonths.Parse(value);
        private static int Int(string value, int fallback) => int.TryParse(value, out var v) ? v : fallback;
        private static bool Bool(string value, bool fallback) => bool.TryParse(value, out var v) ? v : fallback;
    }
}
