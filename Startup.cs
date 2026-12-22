using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Cassandra;
using System.IO;
using System.Reflection;
using Amazon.S3;
using Coflnet.Sky.Auctions.Models;
using Coflnet.Sky.Auctions.Services;
using Coflnet.Sky.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.OpenApi;
using Prometheus;
using StackExchange.Redis;
using Coflnet.Sky.Filter;
using Coflnet.Sky.PlayerName.Client.Api;
using Coflnet.Sky.Api.Client.Api;
using Coflnet.Kafka;
using Coflnet.Core.Security;
using Coflnet.Cassandra;
using System.Net.Security;

namespace Coflnet.Sky.Auctions;
public class Startup
{
    public Startup(IConfiguration configuration)
    {
        Configuration = configuration;
    }

    public IConfiguration Configuration { get; }

    // This method gets called by the runtime. Use this method to add services to the container.
    public void ConfigureServices(IServiceCollection services)
    {
        services.AddControllers().AddNewtonsoftJson(c =>
        {
            // enum string
            c.SerializerSettings.Converters.Add(new Newtonsoft.Json.Converters.StringEnumConverter());
        });
        services.AddSwaggerGen(c =>
        {
            c.SwaggerDoc("v1", new OpenApiInfo { Title = "SkyAuctions", Version = "v1" });
            // Set the comments path for the Swagger JSON and UI.
            var xmlFile = $"{Assembly.GetExecutingAssembly().GetName().Name}.xml";
            var xmlPath = Path.Combine(AppContext.BaseDirectory, xmlFile);
            c.IncludeXmlComments(xmlPath);
            // object values are written as a null-only schema, which the client generator turns into an empty enum
            c.DocumentFilter<Coflnet.OpenApi.NullOnlySchemaDocumentFilter>();
        }).AddSwaggerGenNewtonsoftSupport();

        // Replace with your server version and type.
        // Use 'MariaDbServerVersion' for MariaDB.
        // Alternatively, use 'ServerVersion.AutoDetect(connectionString)'.
        // For common usages, see pull request #1233.
        var serverVersion = new MariaDbServerVersion(new Version(Configuration["MARIADB_VERSION"]));

        // Replace 'YourDbContext' with the name of your own DbContext derived class.
        services.AddDbContext<BaseDbContext>(
            dbContextOptions => dbContextOptions
                .UseMySql(Configuration["DB_CONNECTION"], serverVersion)
                .EnableDetailedErrors()
        );
        services.AddJaeger(Configuration);
        services.AddTransient<BaseService>();
        services.AddPlayerOptOut();
        services.AddSingleton<KafkaCreator>();
        services.AddSingleton<Coflnet.Sky.Kafka.KafkaCreator>();
        services.AddSingleton<INBT, NBT>();
        services.AddSingleton<ItemDetails>();
        services.AddHttpClient();
        services.AddSingleton<IConnectionMultiplexer>(provider => ConnectionMultiplexer.Connect(Configuration["REDIS_HOST"]));
        var cassandraTls = Configuration.GetSection("CASSANDRA:TLS");
        if (cassandraTls.Exists())
            services.AddSingleton(_ => PemTlsOptions.FromConfiguration(cassandraTls));
        services.AddSingleton<ISession>(p =>
        {
            Console.WriteLine("Connecting to Cassandra...");
            var builder = Cluster.Builder().AddContactPoints(Configuration["CASSANDRA:HOSTS"].Split(","))
                .WithLoadBalancingPolicy(new TokenAwarePolicy(new DCAwareRoundRobinPolicy()))
                .WithCompression(global::Cassandra.CompressionType.LZ4)
                .WithCredentials(Configuration["CASSANDRA:USER"], Configuration["CASSANDRA:PASSWORD"])
                .WithDefaultKeyspace(Configuration["CASSANDRA:KEYSPACE"]);

            Console.WriteLine("Connecting to servers " + Configuration["CASSANDRA:HOSTS"]);
            Console.WriteLine("Using keyspace " + Configuration["CASSANDRA:KEYSPACE"]);
            Console.WriteLine("Using replication class " + Configuration["CASSANDRA:REPLICATION_CLASS"]);
            Console.WriteLine("Using replication factor " + Configuration["CASSANDRA:REPLICATION_FACTOR"]);
            Console.WriteLine("Using user " + Configuration["CASSANDRA:USER"]);
            var certificatePaths = Configuration["CASSANDRA:X509Certificate_PATHS"];
            var validationCertificatePath = Configuration["CASSANDRA:X509Certificate_VALIDATION_PATH"];
            if (cassandraTls.Exists())
                builder.WithSSL(p.GetRequiredService<PemTlsOptions>().CreateCassandraSslOptions(cassandraTls["SERVER_NAME"]));
            else if (!string.IsNullOrEmpty(certificatePaths))
            {
                var password = Configuration["CASSANDRA:X509Certificate_PASSWORD"] ?? throw new InvalidOperationException("CASSANDRA:X509Certificate_PASSWORD must be set if CASSANDRA:X509Certificate_PATHS is set.");
                CustomRootCaCertificateValidator certificateValidator = null;
                if (!string.IsNullOrEmpty(validationCertificatePath))
                    certificateValidator = new CustomRootCaCertificateValidator(X509CertificateLoader.LoadPkcs12FromFile(validationCertificatePath, password));
                var sslOptions = new SSLOptions(
                    // TLSv1.2 is required as of October 9, 2019.
                    // See: https://www.instaclustr.com/removing-support-for-outdated-encryption-mechanisms/
                    SslProtocols.Tls12,
                    false,
                    // Custom validator avoids need to trust the CA system-wide.
                    (sender, certificate, chain, errors) => certificateValidator?.Validate(certificate, chain, errors) ?? errors == SslPolicyErrors.None
                ).SetCertificateCollection(new(certificatePaths.Split(',').Select(p => X509CertificateLoader.LoadPkcs12FromFile(p, password)).ToArray()));
                builder.WithSSL(sslOptions);
            }
            var cluster = builder.Build();
            var session = cluster.ConnectAndCreateDefaultKeyspaceIfNotExists(new Dictionary<string, string>()
            {
                            {"class", Configuration["CASSANDRA:REPLICATION_CLASS"]},
                            {"replication_factor", Configuration["CASSANDRA:REPLICATION_FACTOR"]}
            });
            Console.WriteLine("Connected to Cassandra");
            return session;
        });
        // weekly_auctions_2 is being replaced by MariaDB (recent) and the R2 archive (history), see MIGRATION.md
        var auctionTable = ScyllaAuctionTableOptions.From(Configuration);
        services.AddSingleton(auctionTable);
        services.AddSingleton<ScyllaService>();
        services.AddSingleton<QueryService>();
        services.AddSingleton<FilterEngine>();
        services.AddSingleton<UuidLookupService>();
        services.AddTransient<RestoreService>();
        services.AddKeyedSingleton<IConnectionMultiplexer>(Archive.ScyllaArchiveRedis.ServiceKey, (_, _) => Archive.ScyllaArchiveRedis.Connect(Configuration));
        services.AddSingleton(p => new RedisExportJobStore(
            () => p.GetRequiredKeyedService<IConnectionMultiplexer>(Archive.ScyllaArchiveRedis.ServiceKey).GetDatabase()));
        services.AddSingleton<IExportJobStore>(p => p.GetRequiredService<RedisExportJobStore>());
        services.AddSingleton<IMariaDbAuctions, MariaDbExportLive>();
        services.AddSingleton<IExportLive>(p => p.GetRequiredService<IMariaDbAuctions>());
        services.AddSingleton<ExportService>(p =>
        {
            var import = new CassandraExportJobImport(p, p.GetRequiredService<RedisExportJobStore>(), Configuration,
                p.GetRequiredService<ILogger<CassandraExportJobImport>>());
            return new ExportService(p.GetRequiredService<IExportJobStore>(), p.GetRequiredService<IExportLive>(),
                p.GetRequiredService<QueryService>(), p.GetRequiredService<ILogger<ExportService>>(), Configuration,
                p.GetService<S3StorageService>(), p.GetService<Coflnet.Sky.Core.Archive.ArchivedAuctionReader>(), import.ImportAsync);
        });
        services.AddSingleton<ProfileClient>();
        services.AddHostedService(s => s.GetRequiredService<ExportService>());
        services.AddSingleton<Items.Client.Api.IItemsApi>(s => new Items.Client.Api.ItemsApi(Configuration["ITEMS_BASE_URL"]));
        services.AddSingleton<IPricesApi>(s => new PricesApi(Configuration["Api_BASE_URL"]));
        
        // S3 Storage for archived auctions (Cloudflare R2)
        var s3Enabled = Configuration.GetValue<bool>("S3:ENABLED");
        Console.WriteLine($"[Startup] S3:ENABLED = {s3Enabled}");
        if (s3Enabled)
        {
            services.AddSingleton<IAmazonS3>(p =>
            {
                var config = new AmazonS3Config
                {
                    ServiceURL = Configuration["S3:SERVICE_URL"],
                    ForcePathStyle = true, // Required for R2 and most S3-compatible services
                    SignatureVersion = "4", // Cloudflare R2 requires SigV4
                    AuthenticationRegion = Configuration["S3:REGION"] ?? "auto" // Required for SigV4 presigned URLs with custom endpoints
                };
                return new AmazonS3Client(
                    Configuration["S3:ACCESS_KEY"],
                    Configuration["S3:SECRET_KEY"],
                    config);
            });
            
            // Core S3 services
            services.AddSingleton<S3StorageService>();
            services.AddSingleton<AuctionBlobSerializer>();
            services.AddSingleton<S3AuctionBlobService>();
            services.AddSingleton<BloomFilterService>();
            services.AddSingleton<S3PlayerIndexService>();
            services.AddSingleton<S3AuctionStorage>();
            services.AddSingleton<ShadowReadService>();

            // Initialize bloom filter on startup
            services.AddHostedService<BloomFilterInitializer>();
            
            // Backfill services (migrate data to S3)
            if (Configuration.GetValue<bool>("S3:BackfillScylla") && auctionTable.ReadEnabled)
            {
                services.AddHostedService<ScyllaToS3BackfillService>();
            }
            if (Configuration.GetValue<bool>("S3:BackfillMariaDb"))
            {
                services.AddHostedService<MariaDbToS3BackfillService>();
            }

            // Auction archive v2, phase 2: Scylla -> R2 sweep (MIGRATION.md "Phase 2 (v2 blobs)"), off unless ARCHIVE:ENABLED.
            // MariaDB is only read; progress markers live in Redis (ARCHIVE:REDIS_HOST, else SETTINGS_REDIS_HOST), SkyIndexer imports the R2 manifests.
            services.AddSingleton<Archive.S3AuctionBlobStore>();
            services.AddSingleton<Coflnet.Sky.Core.Archive.IAuctionBlobStore>(p => p.GetRequiredService<Archive.S3AuctionBlobStore>());
            services.AddSingleton<Coflnet.Sky.Core.Archive.IArchiveMetaStore>(p => p.GetRequiredService<Archive.S3AuctionBlobStore>());
            // ArchiveContext reads DBConnection/DBVersion (read-only user is enough) for the read side and the sweep
            Coflnet.Sky.Core.Archive.ArchiveContext.SetConfiguration(Configuration);
            // Auction archive v2 read side (/api/archive/v2/..., Controllers/ArchiveV2Controller.cs): R2 blocks + read-only MariaDB index tables
            Coflnet.Sky.Core.Archive.ArchivedAuctionReaderServiceCollectionExtensions.AddArchivedAuctionReader(services);
            services.AddSingleton<Archive.ArchiveReadService>();
            services.AddSingleton<IExportArchive>(p => new ReaderExportArchive(
                p.GetRequiredService<Coflnet.Sky.Core.Archive.ArchivedAuctionReader>(), Archive.ScyllaArchiveOptions.From(Configuration)));
            // the sweep and the audit read weekly_auctions_2
            if (auctionTable.ReadEnabled && (Configuration.GetValue<bool>("ARCHIVE:ENABLED") || Configuration.GetValue<bool>("ARCHIVE:AUDIT_ENABLED")))
            {
                services.AddSingleton<Archive.IScyllaArchiveMarkers>(p => new Archive.RedisScyllaArchiveMarkers(
                    () => p.GetRequiredKeyedService<IConnectionMultiplexer>(Archive.ScyllaArchiveRedis.ServiceKey)));
                if (Configuration.GetValue<bool>("ARCHIVE:ENABLED"))
                    services.AddHostedService<Archive.ScyllaArchiveSweep>();
                // read-only audit of Scylla against the R2 archive (writes only its result objects under auctions/v2/_meta/audit/)
                if (Configuration.GetValue<bool>("ARCHIVE:AUDIT_ENABLED"))
                    services.AddHostedService<Archive.ScyllaArchiveAudit>();
            }
        }

        // Deletion is OFF by default until S3 archive is verified 100% for the targeted period.
        // Toggle S3:EnableDeletion=true (and verify manually first!) to start deleting from MariaDB.
        if (Configuration.GetValue<bool>("S3:EnableDeletion"))
        {
            services.AddHostedService<DeletingBackGroundService>();
        }
        services.AddHostedService<SellsCollector>();

        services.AddTransient<HypixelContext>(options =>
        {
            return new HypixelContext();
        });
        services.AddSingleton<IPlayerNameApi>(di => new PlayerNameApi(Configuration["PLAYERNAME_BASE_URL"]));
        services.AddResponseCaching();
        services.AddResponseCompression();
    }

    // This method gets called by the runtime. Use this method to configure the HTTP request pipeline.
    public void Configure(IApplicationBuilder app, IWebHostEnvironment env)
    {
        if (env.IsDevelopment())
        {
            app.UseDeveloperExceptionPage();
        }
        app.UseExceptionHandler(errorApp =>
        {
            ErrorHandler.Add(errorApp, "auctions");
        });
        app.UseSwagger();
        app.UseSwaggerUI(c =>
        {
            c.SwaggerEndpoint("/swagger/v1/swagger.json", "SkyAuctions v1");
            c.RoutePrefix = "api";
        });

        app.UseResponseCaching();
        app.UseResponseCompression();

        app.UseRouting();

        app.UseAuthorization();

        app.UseEndpoints(endpoints =>
        {
            endpoints.MapMetrics();
            endpoints.MapControllers();
        });
    }
}
