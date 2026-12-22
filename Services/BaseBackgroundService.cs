using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Auctions.Models;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using System.Linq;
using Microsoft.Extensions.Logging;
using Coflnet.Sky.Auctions.Controllers;
using Coflnet.Sky.Core;
using System;
using System.Threading.Channels;
using MoreLinq;
using System.Collections.Generic;
using Coflnet.Sky.SkyAuctionTracker.Services;
using System.Runtime.CompilerServices;
using StackExchange.Redis;
using Cassandra.Data.Linq;
using Cassandra;

namespace Coflnet.Sky.Auctions.Services;

public class SellsCollector : BackgroundService
{
    private const string RedisProgressKey = "lastMigratedAuctionIndex";
    private const int BatchSize = 2500;
    private IServiceScopeFactory scopeFactory;
    private IConfiguration config;
    private ILogger<SellsCollector> logger;
    private ScyllaService scyllaService;
    private S3AuctionBlobService s3Blobs;
    private S3PlayerIndexService s3PlayerIndex;
    private BloomFilterService bloomFilter;
    private static int currentOffset = 0;
    private Prometheus.Counter consumeCount = Prometheus.Metrics.CreateCounter("sky_base_conume", "How many messages were consumed");
    private Prometheus.Counter batchInsertCount = Prometheus.Metrics.CreateCounter("sky_auctions_batch_count", "How many batches were sent to scylla");
    private static Prometheus.Gauge offsetGauge = Prometheus.Metrics.CreateGauge("sky_auctions_offset", "Current offset in the database");
    private readonly bool mirrorLiveDataToS3;

    public SellsCollector(
        IServiceScopeFactory scopeFactory, IConfiguration config, ILogger<SellsCollector> logger, ScyllaService scyllaService,
        S3AuctionBlobService s3Blobs = null, S3PlayerIndexService s3PlayerIndex = null, BloomFilterService bloomFilter = null)
    {
        this.scopeFactory = scopeFactory;
        this.config = config;
        this.logger = logger;
        this.scyllaService = scyllaService;
        this.s3Blobs = s3Blobs;
        this.s3PlayerIndex = s3PlayerIndex;
        this.bloomFilter = bloomFilter;
        this.mirrorLiveDataToS3 = config.GetValue<bool>("S3:MirrorLiveData");
    }
    /// <summary>
    /// Called by asp.net on startup
    /// </summary>
    /// <param name="stoppingToken">is canceled when the applications stops</param>
    /// <returns></returns>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await scyllaService.Create();
       // await MigrateToWeekly();
        logger.LogInformation($"Finished completely");
        await Task.Delay(1000);

        var backoff = new ConsumeBackoff();
        await ConsumeRetryLoop.RunAsync(
            () => ConsumeSells(backoff, stoppingToken),
            backoff,
            (e, wait) => logger.LogError(e, "sell consumption failed, retrying in {delay}", wait),
            Task.Delay,
            stoppingToken);
    }

    private Task ConsumeSells(ConsumeBackoff backoff, CancellationToken stoppingToken)
    {
        return Kafka.KafkaConsumer.ConsumeBatch<SaveAuction>(
                config,
                new string[] { config["TOPICS:SOLD_AUCTION"], config["TOPICS:NEW_AUCTION"] },
                async ab =>
                {
                    await InsertSells(ab);
                    consumeCount.Inc(ab.Count());
                    backoff.Reset();
                },
                stoppingToken,
                "sky-auctions",
                400
        );
    }

    private async Task MigrateToWeekly()
    {
        Console.WriteLine("Migrating to weekly" + GetRandomGuid());
        using var scrope = scopeFactory.CreateScope();
        // from 0 - 200
        await Parallel.ForEachAsync(Enumerable.Range(50, 150).ToList(), new ParallelOptions() { MaxDegreeOfParallelism = 1 }, async (i, c) =>
        {
            var handler = new MigrationHandler<ScyllaAuction, ScyllaAuction>(
                () => scyllaService.AuctionsTable.Where(a => a.Tag == "ENCHANTED_BOOK" && a.TimeKey == i),
                scyllaService.Session,
                scrope.ServiceProvider.GetRequiredService<ILogger<MigrationHandler<ScyllaAuction, ScyllaAuction>>>(),
                scrope.ServiceProvider.GetRequiredService<IConnectionMultiplexer>(),
                () => scyllaService.AuctionsTable,
                a =>
                {
                    return Convert0ids(a);
                }, "ENCHANTED_BOOK_" + i);
            //await handler.Migrate();
            if (i > 100)
                await DeleteHourly(i, "ENCHANTED_BOOK");
            var handler2 = new MigrationHandler<ScyllaAuction, ScyllaAuction>(
                () => scyllaService.AuctionsTable.Where(a => a.Tag == "unknown" && a.TimeKey == i),
                scyllaService.Session,
                scrope.ServiceProvider.GetRequiredService<ILogger<MigrationHandler<ScyllaAuction, ScyllaAuction>>>(),
                scrope.ServiceProvider.GetRequiredService<IConnectionMultiplexer>(),
                () => scyllaService.AuctionsTable,
                a =>
                {
                    return Convert0ids(a);
                }, "unknown" + i);
            //  await handler2.Migrate();
            if (i < 100)
                await DeleteHourly(i, "unknown");
        });
    }

    private async Task DeleteHourly(int i, string tag)
    {
        for (int d = 0; d < 7; d++)
        {
            for (int h = -0; h < 24; h++)
            {
                var maxEnd = new DateTime(2019, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(i * 7 + d).AddHours(h + 2);
                var start = maxEnd.AddHours(-10);

                try
                {
                    await NewMethod(i, tag, maxEnd, start);
                }
                catch (WriteTimeoutException e)
                {
                    logger.LogError(e, $"Timeout Error while deleting {i} {tag} {maxEnd}");
                    for (int m = 0; m < 60; m++)
                    {
                        var adjustedEnd = maxEnd.AddMinutes(m - 58);
                        try
                        {
                            await NewMethod(i, tag, adjustedEnd, adjustedEnd - TimeSpan.FromMinutes(5));
                        }
                        catch (WriteTimeoutException ei)
                        {
                            logger.LogError(ei, $"Timeout Error while deleting minutes {i} {tag} {adjustedEnd}");
                        }
                    }
                }
            }
        }

        async Task NewMethod(int i, string tag, DateTime maxEnd, DateTime start)
        {
            var statement = scyllaService.AuctionsTable.Where(a => a.Tag == tag && a.TimeKey == i && a.IsSold && a.End <= maxEnd && a.End >= start).Delete();
            var res = await statement.ExecuteAsync();
            await scyllaService.AuctionsTable.Where(a => a.Tag == tag && a.TimeKey == i && !a.IsSold && a.End <= maxEnd && a.End >= start).Delete().ExecuteAsync();
            logger.LogInformation($"Deleted {i} {tag} {start}-{maxEnd}");
        }
    }

    private ScyllaAuction Convert0ids(ScyllaAuction a)
    {
        if (a.Id % 1000 == 1)
            logger.LogInformation($"Migrating {a.Uuid} {a.Tag} {a.End}");
        var timeKey = ScyllaService.GetWeekOrDaysSinceStart(a.Tag, a.End);
        return new ScyllaAuction()
        {
            Auctioneer = a.Auctioneer,
            Bids = a.Bids,
            End = a.End,
            HighestBidAmount = a.HighestBidAmount,
            HighestBidder = a.HighestBidder == Guid.Empty ? GetRandomGuid() : a.HighestBidder,
            HighestBidderName = a.HighestBidderName,
            ItemBytes = a.ItemBytes,
            ItemCreatedAt = a.ItemCreatedAt,
            ItemId = a.ItemId,
            NbtLookup = a.NbtLookup,
            ProfileId = a.ProfileId,
            ProfileName = a.ProfileName,
            Start = a.Start,
            Tag = a.Tag,
            Uuid = a.Uuid,
            Coop = a.Coop,
            CoopName = a.CoopName,
            ExtraAttributesJson = a.ExtraAttributesJson,
            Extra = a.Extra,
            ItemLore = a.ItemLore,
            ItemName = a.ItemName,
            ItemUid = a.ItemUid == 0 ? Random.Shared.Next(1, ScyllaService.MaxRandomItemUid) : a.ItemUid,
            StartingBid = a.StartingBid,
            Tier = a.Tier,
            Category = a.Category,
            IsSold = a.IsSold,
            Bin = a.Bin,
            Enchantments = a.Enchantments,
            Color = a.Color,
            Count = a.Count,
            Id = a.Id,
            AuctionUid = a.AuctionUid,
            TimeKey = timeKey
        };
    }


    private static Guid GetRandomGuid()
    {
        // 00000000-0000-0000-0000-00000000xxxx generate random last 4 digits
        return Guid.Parse("00000000-0000-0000-0000-00000000" + Random.Shared.Next(1, int.MaxValue).ToString("X4").PadLeft(4, '0').Truncate(4));
    }

    private async Task Migrate()
    {
        var hadMore = true;
        currentOffset = await CacheService.Instance.GetFromRedis<int>(RedisProgressKey);
        logger.LogInformation($"Starting at {currentOffset}");
        var maxTime = DateTime.UtcNow.AddDays(-14);
        var tag = "";
        var channel = Channel.CreateUnbounded<Func<Task>>();
        StartWorkers(channel, 50);
        while (currentOffset < 597_500_000)
        {
            using var scope = scopeFactory.CreateScope();
            using var context = new HypixelContext();
            logger.LogInformation($"Loading batch {currentOffset} from db");
            var batch = await context.Auctions
                //.Where(a => a.ItemId == i && a.End < maxTime)
                .Where(a => a.Id >= currentOffset && a.Id < currentOffset + BatchSize)
                .Include(a => a.Bids).Include(a => a.Enchantments).Include(a => a.NbtData).Include(a => a.NBTLookup).Include(a => a.CoopMembers)
                //.Skip(offset).Take(batchSize)
                .AsNoTracking().ToListAsync();
            currentOffset += BatchSize;
            hadMore = batch.Count > 0;
            logger.LogInformation($"Loaded batch {currentOffset} from db");

            if (!hadMore)
                continue;
            foreach (var group in batch.GroupBy(a => a.Tag).Select(g => g.Batch(4)))
            {
                foreach (var groupBatch in group)
                {
                    channel.Writer.TryWrite(async () =>
                    {
                        try
                        {
                            await scyllaService.InsertAuctionsOfTag(groupBatch);
                            consumeCount.Inc(groupBatch.Count());
                            batchInsertCount.Inc();
                        }
                        catch (WriteTimeoutException e)
                        {
                            logger.LogError(e, $"Timeout Error while inserting {groupBatch.First().Tag}");
                            throw;
                        }
                        catch (System.Exception)
                        {
                            logger.LogError($"Error while inserting {groupBatch.First().Tag}\n{Newtonsoft.Json.JsonConvert.SerializeObject(groupBatch)}");
                            throw;
                        }
                    });
                }
                if (channel.Reader.Count > 500)
                    await Task.Delay(20);
            }
            foreach (var item in batch.SelectMany(b =>
            {
                foreach (var bid in b.Bids)
                {
                    bid.AuctionId = b.Uuid;
                }
                return b.Bids;
            }).GroupBy(g => g.Bidder).Batch(3).ToList())
            {
                channel.Writer.TryWrite(async () =>
                {
                    try
                    {
                        await scyllaService.InsertBids(item.SelectMany(i => i));
                        batchInsertCount.Inc();
                    }
                    catch (System.Exception)
                    {
                        logger.LogError($"Error while inserting {item.First().Key}\n{Newtonsoft.Json.JsonConvert.SerializeObject(item)}");
                        throw;
                    }
                });
                if (channel.Reader.Count > 200)
                    await Task.Delay(20);
            }
            channel.Writer.TryWrite(async () =>
            {
                var toStore = currentOffset - BatchSize * 5;
                await SetOffset(toStore);
                logger.LogInformation($"Reached offset {currentOffset} {tag} {batch.Last().End}");
            });
            tag = batch.LastOrDefault()?.Tag;
        }
    }

    internal async Task InsertSells(IEnumerable<SaveAuction> ab)
    {
        // opted out players must never reach scylla or the S3 mirror
        ab = ab.ToList();
        foreach (var auction in ab)
            PlayerOptOut.Mask(auction);
        ParallelOptions options = new()
        {
            MaxDegreeOfParallelism = 10
        };
        var bidsTask = Parallel.ForEachAsync(ab.SelectMany(a =>
        {
            foreach (var item in a.Bids)
            {
                item.AuctionId = a.Uuid;
            }
            return a.Bids;
        }).GroupBy(g => g.Bidder).Batch(20).ToList(),
        options,
         async (b, c) =>
        {
            await scyllaService.InsertBids(b.OrderByDescending(b => b.Count()).SelectMany(i => i));
        });
        // with writes off the messages are still consumed and committed: the bids and the S3 mirror need them, and the
        // offsets stay current, so switching writes on again continues with new auctions instead of replaying old ones
        if (scyllaService.TableOptions.WriteEnabled)
            await InsertAuctionRows(ab, options);
        await Task.WhenAll(bidsTask);

        if (mirrorLiveDataToS3)
        {
            try
            {
                await InsertSellsToS3(ab);
            }
            catch (Exception e)
            {
                logger.LogError(e, "S3 live mirroring failed; continuing without blocking Scylla ingestion");
            }
        }
    }

    private Task InsertAuctionRows(IEnumerable<SaveAuction> ab, ParallelOptions options)
    {
        return Parallel.ForEachAsync(ab.GroupBy(a => a.Tag).Select(g => g.Batch(10)).SelectMany(g => g), options,
        async (a, c) =>
        {
            try
            {
                await scyllaService.InsertAuctionsOfTag(a);
            }
            catch (System.Exception)
            {
                logger.LogError($"Error while inserting {a.First().Tag}\n{Newtonsoft.Json.JsonConvert.SerializeObject(a)}");
                throw;
            }
        });
    }

    private async Task InsertSellsToS3(IEnumerable<SaveAuction> ab)
    {
        if (s3Blobs == null || s3PlayerIndex == null || bloomFilter == null)
        {
            logger.LogWarning("S3 live mirroring is enabled but archive services are not registered");
            return;
        }

        // Group by (tag, month) and write to S3
        var groups = ab.GroupBy(a => (Tag: a.Tag ?? "unknown", Month: new DateTime(a.End.Year, a.End.Month, 1)));
        foreach (var group in groups)
        {
            await s3Blobs.WriteAuctions(group.Key.Tag, group.Key.Month, group);
        }

        // Add to Bloom filter and player index
        foreach (var auction in ab)
        {
            if (!AuctionIdentity.TryParseGuid(auction.Uuid, out var uuid))
            {
                logger.LogWarning("Skipping mirrored auction with invalid uuid {Uuid}", auction.Uuid);
                continue;
            }

            bloomFilter.Add(uuid);

            var sellerGuid = AuctionIdentity.ParseGuidOrEmpty(auction.AuctioneerId);
            if (sellerGuid != Guid.Empty)
            {
                s3PlayerIndex.AddParticipations(sellerGuid, new[]
                {
                    new Models.PlayerParticipationEntry
                    {
                        AuctionUid = uuid,
                        End = auction.End,
                        Tag = auction.Tag,
                        Type = Models.ParticipationType.Seller
                    }
                });
            }

            foreach (var bid in auction.Bids ?? Enumerable.Empty<SaveBids>())
            {
                var bidderGuid = AuctionIdentity.ParseGuidOrEmpty(bid.Bidder);
                if (bidderGuid != Guid.Empty)
                {
                    s3PlayerIndex.AddParticipations(bidderGuid, new[]
                    {
                        new Models.PlayerParticipationEntry
                        {
                            AuctionUid = uuid,
                            End = auction.End,
                            Tag = auction.Tag,
                            Type = Models.ParticipationType.Bidder
                        }
                    });
                }
            }
        }

        // Periodically flush player index and Bloom filter
        await s3PlayerIndex.FlushAll();
        await bloomFilter.FlushIfDirty();
    }

    private void StartWorkers(Channel<Func<Task>> channel, int count)
    {
        var errorCount = 0;
        for (int i = 0; i < count; i++)
        {
            _ = Task.Run(async () =>
            {
                while (await channel.Reader.WaitToReadAsync())
                {
                    while (channel.Reader.TryRead(out var action))
                    {
                        try { await action(); errorCount = 0; }
                        catch (Exception e)
                        {
                            logger.LogError(e, "Error while executing action");
                            channel.Writer.TryWrite(action);
                            // thread safe increment
                            Interlocked.Increment(ref errorCount);
                            await Task.Delay(100 * errorCount);
                        }
                    }
                }
            });
        }
    }

    public static async Task SetOffset(int toStore)
    {
        if (Math.Abs(toStore - currentOffset) > BatchSize * 10)
            currentOffset = toStore;
        offsetGauge.Set(toStore);
        await CacheService.Instance.SaveInRedis(RedisProgressKey, toStore);
    }
}