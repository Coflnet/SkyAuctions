using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Cassandra.Data.Linq;
using Coflnet.Sky.Auctions.Services;
using Coflnet.Kafka;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Migrations;
using Confluent.Kafka;
using MessagePack;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;

namespace Coflnet.Sky.Auctions;

public class RestoreService
{
    private readonly ScyllaService scyllaService;
    private readonly UuidLookupService uuidLookup;
    private readonly ILogger<RestoreService> logger;
    private readonly HypixelContext context;
    private readonly IProducer<string, DeleteRequest> deleteProducer;

    public RestoreService(ScyllaService scyllaService, UuidLookupService uuidLookup, HypixelContext context, ILogger<RestoreService> logger, Kafka.KafkaCreator kafkaCreator)
    {
        this.scyllaService = scyllaService;
        this.uuidLookup = uuidLookup;
        this.context = context;
        this.logger = logger;
        deleteProducer = kafkaCreator.BuildProducer<string, DeleteRequest>();
        _ = kafkaCreator.CreateTopicIfNotExist("sky-delete-auctions", 1);
    }

    [MessagePackObject]
    public class DeleteRequest
    {
        [Key(0)]
        public string Uuid { get; set; }
        [Key(1)]
        public long HighestBidAmount { get; set; }
        [Key(2)]
        public int Id { get; set; }
    }

    /// <summary>
    /// Restores an auction from the scylla database
    /// </summary>
    /// <param name="auctionid"></param>
    /// <returns></returns>
    public async Task<SaveAuction> RestoreAuction(Guid auctionid)
    {
        SaveAuction auction;
        try
        {
            auction = await scyllaService.GetCombinedAuction(auctionid);
        }
        catch
        {
            // Fall back to tiered resolution (MariaDB → S3)
            auction = await uuidLookup.ResolveAuction(auctionid);
        }
        if (auction == null)
            throw new CoflnetException("not_found", $"Auction {auctionid} not found in any store");
        await context.Auctions.AddAsync(auction);
        await context.SaveChangesAsync();
        return auction;
    }

    /// <summary>
    /// Requests the deletion of auctions from MariaDB after making sure that Scylla has them, so it is refused when
    /// new auctions are not written to Scylla: MariaDB may then hold the only copy.
    /// </summary>
    public async Task RemoveAuction(params Guid[] auctionids)
    {
        scyllaService.TableOptions.AssertWritable();
        var uids = auctionids.Select(id => AuctionService.Instance.GetId(id.ToString("N")));
        var auctions = await context.Auctions.Where(a => uids.Contains(a.UId))
                        .Include(a => a.Enchantments)
                        .Include(a => a.NbtData)
                        .Include(a => a.NBTLookup)
                        .Include(a => a.CoopMembers)
                        .Include(a => a.Bids)
                        .ToListAsync();

        var archivedVersionTask = auctionids.Select(async id =>
        {
            try
            {
                return await scyllaService.GetCombinedAuction(id);
            }
            catch (System.Exception)
            {
                var fromDb = auctions.Where(a => AuctionIdentity.Matches(id, a.Uuid)).ToList();
                if (fromDb.Count == 0)
                {
                    logger.LogWarning("Auction {0} not found in database", id);
                    return null;
                }
                if (fromDb.Count > 1)
                {
                    logger.LogWarning("Multiple auctions with id {0} found in database {count}", id, fromDb.Count);
                }
                var auction = fromDb.First();
                if (auction.Tag == null && auction.AuctioneerId == null && auction.ProfileId == null && auction.HighestBidAmount == 0 && auction.ItemCreatedAt < new DateTime(2010, 1, 1))
                {
                    // not sure where they are from but they are baically uesless
                    ProduceDelete(auction);
                    return null;
                }
                logger.LogInformation("Auction {0} not found in scylla, inserting {full}", id, JsonConvert.SerializeObject(fromDb));
                await scyllaService.InsertAuction(auction);
                return await scyllaService.GetCombinedAuction(id);
            }
        });
        try
        {
            var archivedAuctions = (await Task.WhenAll(archivedVersionTask))
                .Where(a => a != null)
                .ToDictionary(a => a.Uuid);
            foreach (var auction in auctions)
            {
                await NewMethod(archivedAuctions, auction);
            }
            //await context.SaveChangesAsync();
        }
        catch (Exception e)
        {
            if (auctionids.Length > 1)
            {
                await RemoveAuction(auctionids.Take(auctionids.Length / 2).ToArray());
                await RemoveAuction(auctionids.Skip(auctionids.Length / 2).ToArray());
            }
            else
            {
                logger.LogError(e, "Error while saving trying to delete {0}", auctions.First().Uuid);
                throw;
            }
        }
    }

    private async Task NewMethod(Dictionary<string, SaveAuction> archivedAuctions, SaveAuction auction)
    {
        SaveAuction archivedObj = null;
        try
        {
            archivedObj = archivedAuctions[auction.Uuid];
        }
        catch (Exception)
        {
            await scyllaService.InsertAuction(auction);
            throw;
        }
        if (auction == null)
            return; // already deleted
        archivedObj.FlatenedNBT = null;
        var compareAuction = ScyllaService.CassandraToOld(ScyllaService.ToCassandra(auction));
        if (archivedObj.AuctioneerId == archivedObj.Uuid)
        {
            archivedObj.AuctioneerId = compareAuction.AuctioneerId;
        }
        AdjustForOptimizations(archivedObj);
        AdjustForOptimizations(compareAuction);
        var settings = new JsonSerializerSettings()
        {
            DateTimeZoneHandling = DateTimeZoneHandling.Utc
        };
        var archivedVersion = JsonConvert.SerializeObject(archivedObj);
        var toBeDeleted = JsonConvert.SerializeObject(compareAuction);
        if (toBeDeleted != archivedVersion && archivedObj.HighestBidAmount <= compareAuction.HighestBidAmount)
        {
            Console.WriteLine($"Archived version: {archivedVersion}");
            Console.WriteLine($"To be deleted   : {toBeDeleted}");
            await scyllaService.InsertAuction(auction);
            if (archivedObj.End == compareAuction.End && archivedObj.Start == compareAuction.Start && archivedObj.ItemCreatedAt == compareAuction.ItemCreatedAt || toBeDeleted.Length != archivedVersion.Length)
                throw new CoflnetException("no_match", $"Archived version does not match to be deleted version {JsonConvert.SerializeObject(auction)}");
        }
        /*
                context.Remove(auction);
                context.RemoveRange(auction.Enchantments);
                if (auction.NbtData != null)
                    context.RemoveRange(auction.NbtData);
                context.RemoveRange(auction.NBTLookup);
                context.RemoveRange(auction.CoopMembers);
                context.RemoveRange(auction.Bids);
                */
        ProduceDelete(auction);

        static void AdjustForOptimizations(SaveAuction archivedObj)
        {
            if (archivedObj.ProfileId == archivedObj.AuctioneerId)
                archivedObj.ProfileId = null;
            foreach (var bid in archivedObj.Bids)
            {
                if (bid.ProfileId == bid.Bidder)
                    bid.ProfileId = null;
                // set to be utc don't change timezone 
                if (bid.Timestamp.Kind != DateTimeKind.Utc)
                {
                    // get offset of current locale and revert it
                    bid.Timestamp = bid.Timestamp.AddHours(-TimeZoneInfo.Local.GetUtcOffset(bid.Timestamp).Hours);
                    bid.Timestamp = DateTime.SpecifyKind(bid.Timestamp, DateTimeKind.Utc);
                }
            }
            archivedObj.Bids = archivedObj.Bids.OrderBy(b => b.Amount).ThenBy(b => b.Timestamp).ToList();
            archivedObj.Enchantments = archivedObj.Enchantments.OrderBy(e => e.Type).ToList();
            archivedObj.FlatenedNBT = archivedObj.FlatenedNBT.OrderBy(n => n.Key).ToDictionary(n => n.Key, n => n.Value);
        }
    }

    private void ProduceDelete(SaveAuction auction)
    {
        deleteProducer.Produce("sky-delete-auctions", new Message<string, DeleteRequest> { 
            Key = auction.Uuid, Value = new() { HighestBidAmount = auction.HighestBidAmount, Uuid = auction.Uuid, Id = auction.Id } });
    }

    /// <summary>
    /// Restores all auctions from a player between two dates in batches of 500
    /// </summary>
    /// <param name="playerUuid"></param>
    /// <param name="end"></param>
    /// <returns></returns>
    public async Task RestoreAuctionsFromPlayer(Guid playerUuid, DateTime end)
    {
        var auctions = await scyllaService.GetRecentFromPlayer(playerUuid, end, 500);
        foreach (var item in auctions.GroupBy(a => a.Uuid).Select(g => scyllaService.CombineVersions(g.ToArray())))
        {
            context.Auctions.Add(item);
        }
        await context.SaveChangesAsync();
    }
}