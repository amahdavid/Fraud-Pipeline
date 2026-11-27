# Builds the fraud worker image. Build context is the repo root:
#   docker build -f src/Fraud.Worker/Dockerfile .

# Stage 1: restore and publish with the full SDK.
FROM mcr.microsoft.com/dotnet/sdk:10.0.404 AS build
WORKDIR /repo

# Project files first so `restore` is cached until dependencies change.
COPY Directory.Build.props global.json ./
COPY src/Fraud.Contracts/Fraud.Contracts.csproj src/Fraud.Contracts/
COPY src/Fraud.Worker/Fraud.Worker.csproj src/Fraud.Worker/
RUN dotnet restore src/Fraud.Worker/Fraud.Worker.csproj

COPY src/Fraud.Contracts/ src/Fraud.Contracts/
COPY src/Fraud.Worker/ src/Fraud.Worker/
RUN dotnet publish src/Fraud.Worker/Fraud.Worker.csproj -c Release -o /app --no-restore

# Stage 2: the plain .NET runtime is enough (the worker serves no HTTP), as the non-root `app` user.
FROM mcr.microsoft.com/dotnet/runtime:10.0.15
WORKDIR /app
COPY --from=build /app .
USER app
ENTRYPOINT ["dotnet", "Fraud.Worker.dll"]
