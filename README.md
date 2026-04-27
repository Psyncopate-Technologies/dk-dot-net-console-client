# DK .NET Client (Pattern A)

A .NET 8 console application demonstrating how to authenticate to Confluent Cloud Kafka using Microsoft Entra ID OAuth tokens with **client credentials flow** (client ID + client secret).

## Overview

This pattern is suitable for:
- Workloads running outside Azure (on-prem servers, third-party clouds)
- Drop-in replacement of existing static Kafka API keys
- Local development where Azure Managed Identity (IMDS) is not available

## Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)
- Microsoft Entra ID app registration with a client secret
- Confluent Cloud cluster with workload identity configured
- Network access to the Kafka bootstrap server

## Project Structure

```
dk-dot-net-client/
├── DkDotnetCcClient.csproj    # Project file with NuGet dependencies
├── appsettings.json           # Non-secret configuration
├── Program.cs                 # Main application code
└── README.md                  # This file
```

## Configuration

### appsettings.json

Update the following values to match your environment:

| Field | Description |
|-------|-------------|
| `Kafka:BootstrapServers` | Confluent Cloud bootstrap server URL |
| `Kafka:LogicalCluster` | Kafka cluster ID (lkc-*) |
| `Kafka:IdentityPoolId` | Confluent identity pool ID (pool-*) |
| `Kafka:Topic` | Target topic name |
| `Kafka:GroupId` | Consumer group ID (if consuming) |
| `AzureAd:TenantId` | Microsoft Entra tenant ID |
| `AzureAd:ClientId` | Entra app registration client ID |

### Environment Variable

The client secret must be provided via environment variable (never committed to source control):

```bash
export AZURE_CLIENT_SECRET="<your-client-secret>"
```

## How It Works

1. Application reads configuration from `appsettings.json` and environment variables
2. MSAL acquires an OAuth token using client credentials flow (`client_id` + `client_secret`)
3. The token is passed to Confluent.Kafka via the OAUTHBEARER SASL mechanism
4. Confluent identity pool validates the token claims (`tid`, `aud`) and grants access

## Authentication Flow

```
┌─────────────────┐      ┌─────────────────┐      ┌─────────────────┐
│   .NET Client   │      │   Entra ID      │      │ Confluent Cloud │
└────────┬────────┘      └────────┬────────┘      └────────┬────────┘
         │                        │                        │
         │  POST /oauth2/v2.0/token                        │
         │  (client_id + client_secret)                    │
         │───────────────────────>│                        │
         │                        │                        │
         │  JWT (aud=client_id)   │                        │
         │<───────────────────────│                        │
         │                        │                        │
         │  SASL/OAUTHBEARER + JWT + extensions            │
         │─────────────────────────────────────────────────>│
         │                        │                        │
         │  Authenticated (pool filter matches)            │
         │<─────────────────────────────────────────────────│
```

## Running the Application

```bash
# 1. Set the client secret
export AZURE_CLIENT_SECRET="<your-client-secret>"

# 2. Restore dependencies
dotnet restore

# 3. Run the application
dotnet run
```

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| Confluent.Kafka | 2.6.0 | Kafka client with OAUTHBEARER support |
| Microsoft.Identity.Client | 4.66.2 | MSAL for OAuth token acquisition |
| Microsoft.Extensions.Configuration | 8.0.0 | Configuration management |
| Microsoft.Extensions.Configuration.Json | 8.0.0 | JSON config file support |
| Microsoft.Extensions.Configuration.EnvironmentVariables | 8.0.0 | Environment variable support |

## Security Considerations

- **Never commit secrets** - The `AZURE_CLIENT_SECRET` must be provided via environment variable
- **Secret rotation** - Client secrets expire (default 24 months); plan for rotation
- **Token caching** - MSAL caches tokens automatically; do not fetch a new token per message
- **Secure storage** - In production, consider using Azure Key Vault for secret storage

## Troubleshooting

| Issue | Solution |
|-------|----------|
| `AZURE_CLIENT_SECRET is not set` | Set the environment variable before running |
| `SASL handshake failed` | Verify identity pool ID and cluster configuration |
| `invalid_token` / `invalid issuer` | Ensure the Entra app has `accessTokenAcceptedVersion: 2` in its manifest |
| Connection timeout | Check network access to the bootstrap server |

## Related Documentation

- [Confluent Cloud OAuth/OIDC for Kafka clients](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/identity-providers/oauth/clients/configure-kafka-client.html)
- [MSAL .NET documentation](https://learn.microsoft.com/azure/active-directory/develop/msal-net-initializing-client-applications)
- [Microsoft Entra workload identities](https://learn.microsoft.com/azure/active-directory/workload-identities/workload-identities-overview)
