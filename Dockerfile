FROM mcr.microsoft.com/dotnet/sdk:10.0-noble@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS build
WORKDIR /build
# bump to force a fresh clone of the dev and SkyFilter repos (layer cache otherwise reuses an old clone)
ARG CACHEBUST=20261213
RUN git init dev && git -C dev remote add origin https://github.com/Coflnet/HypixelSkyblock.git && git -C dev fetch --depth=1 origin 2df0f7c7a34c8c04653e4cf7c02ab6805876eb7a && git -C dev checkout --detach FETCH_HEAD
RUN git clone --depth=1 https://github.com/Coflnet/SkyFilter.git
# Update the published core manifest without changing the pinned source revision.
RUN dotnet add dev/hypixel.csproj package Microsoft.AspNetCore.Mvc.NewtonsoftJson --version 10.0.16 --no-restore \
    && dotnet add dev/hypixel.csproj package Microsoft.Bcl.Cryptography --version 10.0.16 --no-restore
WORKDIR /build/sky
COPY SkyAuctions.csproj SkyAuctions.csproj
RUN dotnet restore
COPY . .
RUN dotnet publish -c release -o /app /p:UseAppHost=false /p:PublishReadyToRun=true

FROM ghcr.io/coflnet/aspnet:10.0-noble@sha256:0215c12aa94887b0495fbea515dbbff208916c2328cf7c351c1e35fe3e21365f
COPY --from=build --chown=$APP_UID:$APP_UID /app .

ENTRYPOINT ["dotnet", "SkyAuctions.dll", "--hostBuilder:reloadConfigOnChange=false"]
