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
string groupId       = cfg["Kafka:GroupId"]!;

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

// ============================================================================
// PRODUCER: Send 10 messages
// ============================================================================
Console.WriteLine("=== PRODUCER ===");
Console.WriteLine($"Producing 10 messages to topic: {topic}\n");

var producerCfg = new ProducerConfig
{
    BootstrapServers = bootstrap,
    SecurityProtocol = SecurityProtocol.SaslSsl,
    SaslMechanism    = SaslMechanism.OAuthBearer,
};

using var producer = new ProducerBuilder<string, string>(producerCfg)
    .SetOAuthBearerTokenRefreshHandler(OnTokenRefresh)
    .Build();

var messageKeys = new List<string>();
for (int i = 1; i <= 10; i++)
{
    var key = $"msg-{i}-{DateTime.UtcNow:yyyyMMddHHmmss}";
    var value = $"Message {i} of 10 - Hello from Pattern A (client_id + client_secret)";

    var dr = await producer.ProduceAsync(topic, new Message<string, string>
    {
        Key   = key,
        Value = value,
    });

    messageKeys.Add(key);
    Console.WriteLine($"  [{i:D2}] Delivered: {dr.TopicPartitionOffset}");
}

producer.Flush(TimeSpan.FromSeconds(10));
Console.WriteLine("\nAll 10 messages produced successfully!\n");

// ============================================================================
// CONSUMER: Read messages
// ============================================================================
Console.WriteLine("=== CONSUMER ===");
Console.WriteLine($"Consuming messages from topic: {topic}");
Console.WriteLine($"Consumer group: {groupId}\n");

var consumerCfg = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    SecurityProtocol = SecurityProtocol.SaslSsl,
    SaslMechanism    = SaslMechanism.OAuthBearer,
    GroupId          = groupId,
    AutoOffsetReset  = AutoOffsetReset.Earliest,
    EnableAutoCommit = true,
};

using var consumer = new ConsumerBuilder<string, string>(consumerCfg)
    .SetOAuthBearerTokenRefreshHandler(OnTokenRefresh)
    .Build();

consumer.Subscribe(topic);

int consumedCount = 0;
int maxWaitSeconds = 30;
var cts = new CancellationTokenSource(TimeSpan.FromSeconds(maxWaitSeconds));

Console.WriteLine($"Waiting for messages (timeout: {maxWaitSeconds}s)...\n");

try
{
    while (consumedCount < 10 && !cts.Token.IsCancellationRequested)
    {
        var consumeResult = consumer.Consume(cts.Token);

        if (consumeResult != null && !consumeResult.IsPartitionEOF)
        {
            consumedCount++;
            Console.WriteLine($"  [{consumedCount:D2}] Key: {consumeResult.Message.Key}");
            Console.WriteLine($"       Value: {consumeResult.Message.Value}");
            Console.WriteLine($"       Partition: {consumeResult.Partition}, Offset: {consumeResult.Offset}\n");
        }
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine($"Consumer timeout after {maxWaitSeconds} seconds.");
}
finally
{
    consumer.Close();
}

Console.WriteLine($"=== SUMMARY ===");
Console.WriteLine($"Messages produced: 10");
Console.WriteLine($"Messages consumed: {consumedCount}");
Console.WriteLine($"Status: {(consumedCount >= 10 ? "SUCCESS" : "PARTIAL - some messages may not have been consumed")}");
