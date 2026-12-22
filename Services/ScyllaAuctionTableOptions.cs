using Coflnet.Sky.Core;
using Microsoft.Extensions.Configuration;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Whether new auctions are written to and auctions are read from the Scylla table <c>weekly_auctions_2</c>
/// (<c>SCYLLA_AUCTIONS:WRITE_ENABLED</c> and <c>SCYLLA_AUCTIONS:READ_ENABLED</c>, both default to true), see MIGRATION.md.
/// The bids and query_archive tables are not affected, and privacy exports and erasures use the table for as long as it exists.
/// </summary>
/// <param name="writeSetting">The configured write setting</param>
/// <param name="readSetting">The configured read setting</param>
public class ScyllaAuctionTableOptions(bool writeSetting = true, bool readSetting = true)
{
    /// <summary>Config key of the write setting.</summary>
    public const string WriteKey = "SCYLLA_AUCTIONS:WRITE_ENABLED";
    /// <summary>Config key of the read setting.</summary>
    public const string ReadKey = "SCYLLA_AUCTIONS:READ_ENABLED";

    /// <summary>The table may be read (and is created on startup).</summary>
    public bool ReadEnabled { get; } = readSetting;

    /// <summary>
    /// New auctions are written to the table, so it has the recent ones. Never true without reads: an insert reads the stored
    /// row first, and with reads off nothing may touch the table.
    /// </summary>
    public bool WriteEnabled { get; } = writeSetting && readSetting;

    /// <summary>Reads both settings; a value that is no boolean fails the start.</summary>
    public static ScyllaAuctionTableOptions From(IConfiguration config)
        => new(config.GetValue(WriteKey, true), config.GetValue(ReadKey, true));

    /// <summary>Throws the documented 400 answer when new auctions may not be written.</summary>
    public void AssertWritable()
    {
        if (!WriteEnabled)
            throw new CoflnetException("scylla_auction_writes_disabled", "Writing auctions to ScyllaDB is switched off");
    }

    /// <summary>Throws the documented 400 answer when the table may not be read.</summary>
    public void AssertReadable()
    {
        if (!ReadEnabled)
            throw new CoflnetException("scylla_auction_reads_disabled", "Reading auctions from ScyllaDB is switched off");
    }
}
