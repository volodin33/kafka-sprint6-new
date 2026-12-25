using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using KafkaApp.Serialization;

namespace KafkaApp.Tests;

public class TelemetrySampleTests
{
    private static readonly SerializationContext Context = new(MessageComponentType.Value, "telemetry.binary");
    private readonly IMessageSerializer<TelemetrySample> _serializer =
        new SerializerRegistry().Resolve<TelemetrySample>(SerializationFormat.Binary);

    [Theory]
    [InlineData(965, 78, "1103C54E00")]
    [InlineData(899, 78, "1103834E01")]
    [InlineData(900, 40, "1103842800")]
    [InlineData(900, 140, "1103848C00")]
    [InlineData(900, 49, "1103843100")]
    [InlineData(965, 101, "1103C56500")]
    [InlineData(900, 39, "1103842701")]
    [InlineData(900, 141, "1103848D01")]
    [InlineData(765, 112, "1102FD7001")]
    public void Encode_WritesBigEndianAndAlarmBit(ushort spo2X10, byte heartRate, string expected)
    {
        var sample = TelemetrySample.FromReading(17, spo2X10, heartRate, 90.0, 40, 140);

        var bytes = _serializer.Serialize(sample, Context);

        Assert.Equal(Convert.FromHexString(expected), bytes);
        Assert.Equal(sample, _serializer.Deserialize(bytes, false, Context));
    }

    [Theory]
    [InlineData(949, 65, true)]
    [InlineData(950, 65, false)]
    [InlineData(965, 59, true)]
    [InlineData(965, 60, false)]
    [InlineData(965, 120, false)]
    [InlineData(965, 121, true)]
    public void FromReading_UsesConfiguredThresholdsInsteadOfDefaults(ushort spo2X10, byte heartRate, bool expectedAlarm)
    {
        var sample = TelemetrySample.FromReading(17, spo2X10, heartRate, 95.0, 60, 120);

        Assert.Equal(expectedAlarm, sample.Alarm);
    }

    [Fact]
    public void Next_GeneratesBothCategoriesUsingConfiguredThresholds()
    {
        const double spo2Below = 95.0;
        const int hrBelow = 60;
        const int hrAbove = 120;
        var samples = Enumerable.Range(0, 2000)
            .Select(_ => TelemetrySample.Next(17, spo2Below, hrBelow, hrAbove))
            .ToList();

        Assert.Contains(samples, s => s.Alarm);
        Assert.Contains(samples, s => !s.Alarm);
        Assert.All(samples, s =>
            Assert.Equal(s.Spo2X10 / 10.0 < spo2Below || s.HeartRate < hrBelow || s.HeartRate > hrAbove, s.Alarm));
    }

    [Fact]
    public void Encode_RequiresNonZeroDeviceId()
    {
        var sample = TelemetrySample.FromReading(0, 965, 78, 90.0, 40, 140);

        Assert.Throws<ArgumentOutOfRangeException>(() => _serializer.Serialize(sample, Context));
        Assert.Equal(1, _serializer.Serialize(sample with { DeviceId = 1 }, Context)[0]);
        Assert.Equal(255, _serializer.Serialize(sample with { DeviceId = 255 }, Context)[0]);
    }

    [Fact]
    public void BinarySerializer_PreservesExplicitAlarmFlag()
    {
        var frame = Convert.FromHexString("1103C54E01");
        var sample = _serializer.Deserialize(frame, false, Context);

        Assert.True(sample.Alarm);
        Assert.Equal(frame, _serializer.Serialize(sample, Context));
    }
}
