using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Identity.Client;

var cfg = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json", optional: false)
    .AddEnvironmentVariables()
    .Build();

string tenantId      = cfg["AzureAd:TenantId"]!;
string clientId      = cfg["AzureAd:ClientId"]!;
string clientSecret  = Environment.GetEnvironmentVariable("AZURE_CLIENT_SECRET")
    ?? throw new InvalidOperationException("AZURE_CLIENT_SECRET is not set.");

string bootstrap     = cfg["Kafka:BootstrapServers"]!;
string logicalCluster= cfg["Kafka:LogicalCluster"]!;
string identityPool  = cfg["Kafka:IdentityPoolId"]!;
string topic         = cfg["Kafka:Topic"]!;

// MSAL — confidential client, client_credentials flow.
var msal = ConfidentialClientApplicationBuilder
    .Create(clientId)
    .WithTenantId(tenantId)
    .WithClientSecret(clientSecret)
    .Build();

// /.default scope -> aud == clientId in the resulting v2 token.
string[] scopes = new[] { $"{clientId}/.default" };

void OnTokenRefresh(IClient client, string _)
{
    var result = msal.AcquireTokenForClient(scopes).ExecuteAsync()
                     .GetAwaiter().GetResult();

    // Confluent identity-pool extensions go on the OAUTHBEARER message.
    var extensions = new Dictionary<string, string>
    {
        ["logicalCluster"] = logicalCluster,
        ["identityPoolId"] = identityPool,
    };

    client.OAuthBearerSetToken(
        result.AccessToken,
        result.ExpiresOn.ToUnixTimeMilliseconds(),
        principalName: "kafka-client",
        extensions);
}

var producerCfg = new ProducerConfig
{
    BootstrapServers = bootstrap,
    SecurityProtocol = SecurityProtocol.SaslSsl,
    SaslMechanism    = SaslMechanism.OAuthBearer,
};

using var producer = new ProducerBuilder<string, string>(producerCfg)
    .SetOAuthBearerTokenRefreshHandler(OnTokenRefresh)
    .Build();

var dr = await producer.ProduceAsync(topic, new Message<string, string>
{
    Key   = $"demo-{DateTime.UtcNow:O}",
    Value = "Hello from Pattern A (client_id + client_secret).",
});
Console.WriteLine($"Delivered to {dr.TopicPartitionOffset}");
producer.Flush(TimeSpan.FromSeconds(10));
