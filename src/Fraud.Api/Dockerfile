# Builds the transactions API image. Build context is the repo root:
#   docker build -f src/Fraud.Api/Dockerfile .

# Stage 1: restore and publish with the full SDK.
FROM mcr.microsoft.com/dotnet/sdk:10.0.404 AS build
WORKDIR /repo

# Copy only project files first so `restore` is cached until dependencies change.
COPY Directory.Build.props global.json ./
COPY src/Fraud.Contracts/Fraud.Contracts.csproj src/Fraud.Contracts/
COPY src/Fraud.Api/Fraud.Api.csproj src/Fraud.Api/
RUN dotnet restore src/Fraud.Api/Fraud.Api.csproj

COPY src/Fraud.Contracts/ src/Fraud.Contracts/
COPY src/Fraud.Api/ src/Fraud.Api/
RUN dotnet publish src/Fraud.Api/Fraud.Api.csproj -c Release -o /app --no-restore

# Stage 2: run on the smaller ASP.NET runtime image, as its non-root `app` user.
FROM mcr.microsoft.com/dotnet/aspnet:10.0.15
WORKDIR /app
COPY --from=build /app .
USER app
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "Fraud.Api.dll"]
