FROM mcr.microsoft.com/dotnet/sdk:10.0-noble@sha256:aff8e56307cc2389d1b07d60a2d9512402361d445be6e24630e1edf89ae50bcd AS build
WORKDIR /build
# bump to force a fresh clone of the dev and SkyFilter repos (layer cache otherwise reuses an old clone)
ARG CACHEBUST=20261031
RUN git init dev && git -C dev remote add origin https://github.com/Coflnet/HypixelSkyblock.git && git -C dev fetch --depth=1 origin f023ec4f9e1a5fad5b5b43e8990d860b53e87835 && git -C dev checkout --detach FETCH_HEAD
RUN git init SkyFilter && git -C SkyFilter remote add origin https://github.com/Coflnet/SkyFilter.git && git -C SkyFilter fetch --depth=1 origin 686a44dd0c2688fc99e289fd0c6e9dc8d8dfd116 && git -C SkyFilter checkout --detach FETCH_HEAD
WORKDIR /build/sky
COPY SkyAuctions.csproj SkyAuctions.csproj
RUN dotnet restore
COPY . .
RUN dotnet publish -c release -o /app /p:UseAppHost=false /p:PublishReadyToRun=true

FROM mcr.microsoft.com/dotnet/aspnet:10.0.16-noble@sha256:e4f02c02f087efd118ac2d279306df7ef2c686945dd9e42e53a5666564830cd7
RUN apt-get update \
    && apt-get install -y --only-upgrade --no-install-recommends libc6 libc-bin \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app

COPY --from=build --chown=$APP_UID:$APP_UID /app .

ENV ASPNETCORE_URLS=http://+:8000 \
    DOTNET_EnableDiagnostics=0 \
    COMPlus_EnableDiagnostics=0 \
    DOTNET_RUNNING_IN_CONTAINER=true \
    HOME=/tmp \
    TMPDIR=/tmp

USER $APP_UID

ENTRYPOINT ["dotnet", "SkyAuctions.dll", "--hostBuilder:reloadConfigOnChange=false"]
