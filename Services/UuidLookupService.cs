using System;
using System.Linq;
using System.Threading.Tasks;
using Coflnet.Sky.Auctions.Archive;
using Coflnet.Sky.Core;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Prometheus;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>
/// Tiered UUID resolution: MariaDB → R2 archive v2 → ScyllaDB and its legacy S3 v1 fallback.
/// </summary>
public class UuidLookupService
{
    internal static readonly Counter Hits = Metrics.CreateCounter("sky_auctions_lookup_hits", "Successful auction UUID lookups by tier", "tier");
    internal static readonly Counter Misses = Metrics.CreateCounter("sky_auctions_lookup_misses", "Auction UUID lookups with no result from any tier");
    internal static readonly Counter Errors = Metrics.CreateCounter("sky_auctions_lookup_errors", "Auction UUID lookup failures by tier", "tier");

    private readonly IServiceScopeFactory scopeFactory;
    private readonly ScyllaService scyllaService;
    private readonly ILogger<UuidLookupService> logger;
    private readonly ArchiveReadService archive;

    /// <summary>
    /// Creates a new UuidLookupService
    /// </summary>
    public UuidLookupService(
        IServiceScopeFactory scopeFactory,
        ScyllaService scyllaService,
        ILogger<UuidLookupService> logger,
        ArchiveReadService archive = null)
    {
        this.scopeFactory = scopeFactory;
        this.scyllaService = scyllaService;
        this.logger = logger;
        this.archive = archive;
    }

    /// <summary>
    /// Resolves an auction by UUID, checking multiple storage tiers
    /// </summary>
    /// <param name="uuid">The auction UUID</param>
    /// <returns>The auction if found, null otherwise</returns>
    public async Task<SaveAuction> ResolveAuction(Guid uuid) => (await Resolve(uuid, combineVersions: true)).FirstOrDefault();

    /// <summary>Returns the versions from the first tier with a result.</summary>
    public Task<SaveAuction[]> ResolveVersions(Guid uuid) => Resolve(uuid, combineVersions: false);

    private async Task<SaveAuction[]> Resolve(Guid uuid, bool combineVersions)
    {
        var dbAuctions = await TryTier("mariadb", uuid, async () =>
        {
            var auction = await FindInMariaDb(uuid);
            if (auction != null)
                PlayerOptOut.Mask(auction);
            return auction == null ? null : new[] { auction };
        });
        if (dbAuctions != null)
            return dbAuctions;

        if (archive != null)
        {
            var archived = await TryTier("archive", uuid, async () =>
            {
                var auction = await archive.FindAuctionAsync(uuid);
                return auction == null ? null : new[] { auction };
            });
            if (archived != null)
                return archived;
        }

        var scylla = await TryTier("scylla", uuid, async () =>
        {
            var versions = await FindInScylla(uuid);
            foreach (var auction in versions)
                PlayerOptOut.Mask(auction); // Includes the legacy S3 v1 fallback.
            return combineVersions && versions.Length > 1 ? new[] { scyllaService.CombineVersions(versions) } : versions;
        });
        if (scylla != null)
        {
            logger.LogInformation("Scylla fallback found auction {Uuid} ending {End}", uuid, scylla[0].End);
            return scylla;
        }

        Misses.Inc();
        logger.LogInformation("UUID {Uuid} not found in MariaDB, the archive, or Scylla", uuid);
        return Array.Empty<SaveAuction>();
    }

    private async Task<SaveAuction[]> TryTier(string tier, Guid uuid, Func<Task<SaveAuction[]>> lookup)
    {
        try
        {
            var result = await lookup();
            if (result == null || result.Length == 0)
                return null;
            Hits.WithLabels(tier).Inc();
            return result;
        }
        catch (Exception e)
        {
            Errors.WithLabels(tier).Inc();
            logger.LogWarning(e, "Auction lookup in {Tier} failed for {Uuid}", tier, uuid);
            return null;
        }
    }

    /// <summary>MariaDB tier (a seam for tests).</summary>
    protected virtual async Task<SaveAuction> FindInMariaDb(Guid uuid)
    {
        using var scope = scopeFactory.CreateScope();
        var context = scope.ServiceProvider.GetRequiredService<HypixelContext>();
        var uid = AuctionService.Instance.GetId(uuid.ToString("N"));
        return await context.Auctions.AsNoTracking().WithAuctionDetails()
            .FirstOrDefaultAsync(a => a.UId == uid);
    }

    /// <summary>Scylla tier (a seam for tests), including the legacy S3 fallback.</summary>
    protected virtual Task<SaveAuction[]> FindInScylla(Guid uuid) => scyllaService.GetAuction(uuid);
}
