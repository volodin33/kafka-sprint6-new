using KafkaApp.Configuration;
using Microsoft.Extensions.Configuration;

namespace KafkaApp.Tests.Configuration;

public class TelemetryConfigurationTests
{
    [Fact]
    public void ApplicationSettings_UseSharedClientLists()
    {
        var settings = new ConfigurationBuilder()
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.json"))
            .Build();

        var producers = settings.GetRequiredSection("Producers").Get<ProducerOptions[]>();
        var consumers = settings.GetRequiredSection("Consumers").Get<ConsumerOptions[]>();
        Assert.NotNull(producers);
        Assert.NotNull(consumers);
        var producer = Assert.Single(producers);
        Assert.False(producer.Enabled);
        Assert.Equal(SerializationFormat.Binary, producer.SerializationFormat);
        Assert.Equal("telemetry.binary", producer.Topic);
        Assert.Equal(17, producer.DeviceId);
        Assert.Equal(1000, producer.SendIntervalMs);
        Assert.Equal(90.0, producer.AlarmSpo2Below);
        Assert.Equal(40, producer.AlarmHeartRateBelow);
        Assert.Equal(140, producer.AlarmHeartRateAbove);
        var expected = new[]
        {
            (Name: "all", Group: "spx-all", CertDir: "raw"),
            (Name: "alarm", Group: "spx-alarm", CertDir: "alerts")
        };
        Assert.Equal(2, consumers.Length);
        foreach (var (name, group, certDir) in expected)
        {
            var consumer = Assert.Single(consumers, c => c.Name == name);
            Assert.Equal(SerializationFormat.Json, consumer.SerializationFormat);
            Assert.Equal(name, consumer.Topic);
            Assert.Equal(group, consumer.GroupId);
            Assert.Equal(certDir, consumer.CertificateDirectory);
            Assert.Equal(ReadMode.Single, consumer.ReadMode);
            Assert.Equal(CommitMode.Manual, consumer.CommitMode);
            Assert.False(consumer.Enabled);
        }
    }

    [Theory]
    [InlineData("device", new[] { "producer" }, new string[0])]
    [InlineData("all", new string[0], new[] { "all" })]
    [InlineData("alarm", new string[0], new[] { "alarm" })]
    public void EnvironmentProfiles_EnableOnlyTheirOwnClients(
        string environment, string[] expectedProducers, string[] expectedConsumers)
    {
        var settings = new ConfigurationBuilder()
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.json"))
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, $"appsettings.{environment}.json"))
            .Build();

        var producers = settings.GetRequiredSection("Producers").Get<ProducerOptions[]>();
        var consumers = settings.GetRequiredSection("Consumers").Get<ConsumerOptions[]>();
        Assert.NotNull(producers);
        Assert.NotNull(consumers);
        var enabledProducers = producers.Where(p => p.Enabled).Select(p => p.Name);
        var enabledConsumers = consumers.Where(c => c.Enabled).Select(c => c.Name);

        Assert.Equal(expectedProducers, enabledProducers);
        Assert.Equal(expectedConsumers, enabledConsumers);
    }

    [Theory]
    [InlineData(0, "all")]
    [InlineData(1, "alarm")]
    public void Consumers_EnableIndependentlyViaConfigurationOverride(int enabledIndex, string expectedName)
    {
        var settings = new ConfigurationBuilder()
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.json"))
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                [$"Consumers:{enabledIndex}:Enabled"] = "true"
            })
            .Build();

        var consumers = settings.GetRequiredSection("Consumers").Get<ConsumerOptions[]>();
        Assert.NotNull(consumers);
        var enabled = consumers.Where(c => c.Enabled).Select(c => c.Name).ToArray();
        Assert.Equal([expectedName], enabled);
    }

    [Fact]
    public void Clients_CanUseIndependentCredentials()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            File.WriteAllText(Path.Join(root.FullName, "ca.cer"), "test-ca");
            var producer = new ProducerOptions { CertificateDirectory = "monitor" };
            var first = new ConsumerOptions { CertificateDirectory = "first" };
            var second = new ConsumerOptions { CertificateDirectory = "second" };
            foreach (var name in new[] { "monitor", "first", "second" })
            {
                var directory = root.CreateSubdirectory(name).FullName;
                File.WriteAllText(Path.Join(directory, "keystore.pfx"), "test-store");
                File.WriteAllText(Path.Join(directory, "password"), $"test-{name}\r\n");
            }

            var kafka = new KafkaOptions { CertificatesPath = root.FullName, BootstrapServers = "kafka:9092" };
            kafka.LoadCredentials([producer], [first, second]);

            Assert.Equal("test-monitor", KafkaConfigMapper.ToProducerConfig(kafka, producer).SslKeystorePassword);
            Assert.Equal("test-first", KafkaConfigMapper.ToConsumerConfig(kafka, first).SslKeystorePassword);
            Assert.Equal("test-second", KafkaConfigMapper.ToConsumerConfig(kafka, second).SslKeystorePassword);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }
}
