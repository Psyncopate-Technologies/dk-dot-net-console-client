# DK .NET Console Client (Pattern A)

A .NET 8 console application demonstrating how to authenticate to Confluent Cloud Kafka using Microsoft Entra ID OAuth tokens with **client credentials flow** (client ID + client secret).

This application **produces 10 messages** to a Kafka topic and then **consumes them back**, demonstrating both producer and consumer functionality with OAuth authentication.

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
├── Program.cs                 # Main application (producer + consumer)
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
| `Kafka:GroupId` | Consumer group ID for consuming messages |
| `AzureAd:TenantId` | Microsoft Entra tenant ID |
| `AzureAd:ClientId` | Entra app registration client ID |

### Environment Variable

The client secret must be provided via environment variable (never committed to source control):

```bash
export AZURE_CLIENT_SECRET="<your-client-secret>"
```

## What the Application Does

1. **Produces 10 messages** to the configured Kafka topic
   - Each message has a unique key: `msg-{number}-{timestamp}`
   - Message value: `Message {n} of 10 - Hello from Pattern A...`

2. **Consumes messages** from the same topic
   - Uses the configured consumer group
   - Waits up to 30 seconds for messages
   - Displays key, value, partition, and offset for each message

3. **Prints a summary** showing messages produced vs consumed

## Running the Application

```bash
# 1. Set the client secret
export AZURE_CLIENT_SECRET="<your-client-secret>"

# 2. Navigate to the project directory
cd dk-dot-net-client

# 3. Restore dependencies
dotnet restore

# 4. Run the application
dotnet run
```

## Expected Output

```
=== PRODUCER ===
Producing 10 messages to topic: dev.deal.calc.mergerarb.json

  [01] Delivered: dev.deal.calc.mergerarb.json [0] @15
  [02] Delivered: dev.deal.calc.mergerarb.json [0] @16
  [03] Delivered: dev.deal.calc.mergerarb.json [0] @17
  [04] Delivered: dev.deal.calc.mergerarb.json [0] @18
  [05] Delivered: dev.deal.calc.mergerarb.json [0] @19
  [06] Delivered: dev.deal.calc.mergerarb.json [0] @20
  [07] Delivered: dev.deal.calc.mergerarb.json [0] @21
  [08] Delivered: dev.deal.calc.mergerarb.json [0] @22
  [09] Delivered: dev.deal.calc.mergerarb.json [0] @23
  [10] Delivered: dev.deal.calc.mergerarb.json [0] @24

All 10 messages produced successfully!

=== CONSUMER ===
Consuming messages from topic: dev.deal.calc.mergerarb.json
Consumer group: dk-confluent-dev-mergerarb-madam-group

Waiting for messages (timeout: 30s)...

  [01] Key: msg-1-20260427120000
       Value: Message 1 of 10 - Hello from Pattern A (client_id + client_secret)
       Partition: 0, Offset: 15

  [02] Key: msg-2-20260427120000
       Value: Message 2 of 10 - Hello from Pattern A (client_id + client_secret)
       Partition: 0, Offset: 16

  ... (8 more messages)

=== SUMMARY ===
Messages produced: 10
Messages consumed: 10
Status: SUCCESS
```

## How It Works

### Authentication Flow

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

### Producer Flow
1. MSAL acquires OAuth token using client credentials
2. Token is passed to Kafka producer via OAUTHBEARER handler
3. Producer sends 10 messages to the topic
4. Each delivery is confirmed with partition and offset

### Consumer Flow
1. Same OAuth token refresh mechanism
2. Consumer subscribes to the topic with a consumer group
3. Messages are consumed with `AutoOffsetReset.Earliest`
4. Displays message details (key, value, partition, offset)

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
| Consumer timeout (no messages) | Check consumer group permissions in the identity pool |
| `Group authorization failed` | Add consumer group prefix to pool's `consumer_group_prefixes` |

## Related Documentation

- [Confluent Cloud OAuth/OIDC for Kafka clients](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/identity-providers/oauth/clients/configure-kafka-client.html)
- [MSAL .NET documentation](https://learn.microsoft.com/azure/active-directory/develop/msal-net-initializing-client-applications)
- [Microsoft Entra workload identities](https://learn.microsoft.com/azure/active-directory/workload-identities/workload-identities-overview)
