using System.Text.Json.Serialization;

namespace KafkaApp.Messages;

public sealed class TelemetryMessage
{
    [JsonPropertyName("device_id")]
    public int DeviceId { get; init; }

    [JsonPropertyName("spo2")]
    public double Spo2 { get; init; }

    [JsonPropertyName("heart_rate")]
    public int HeartRate { get; init; }

    [JsonPropertyName("device_alarm")]
    public bool DeviceAlarm { get; init; }

    [JsonPropertyName("ts_ms")]
    public long TsMs { get; init; }
}
