# Build from the solution directory: docker build -f PrDelivery.Worker/Dockerfile -t pr-delivery-worker .
# The runner starts the image with no network, a read-only root file system and the user that the deployment manifest
# names. The worker reads /bifrost/request.json and writes /bifrost/out/result.json.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish PrDelivery.Worker/PrDelivery.Worker.csproj -c Release -o /app

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
USER 65534:65534
ENTRYPOINT ["dotnet", "/app/PrDelivery.Worker.dll"]
