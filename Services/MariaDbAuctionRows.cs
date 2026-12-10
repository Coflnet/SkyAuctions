using System.Linq;
using Coflnet.Sky.Core;
using Microsoft.EntityFrameworkCore;

namespace Coflnet.Sky.Auctions.Services;

internal static class MariaDbAuctionRows
{
    internal static IQueryable<SaveAuction> WithAuctionDetails(this IQueryable<SaveAuction> auctions) => auctions
        .Include(a => a.Bids)
        .Include(a => a.Enchantments)
        .Include(a => a.NbtData)
        .Include(a => a.NBTLookup)
        .Include(a => a.CoopMembers);
}
