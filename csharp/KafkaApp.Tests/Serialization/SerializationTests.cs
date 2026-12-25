using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using KafkaApp.Serialization;
using Microsoft.Extensions.Configuration;

namespace KafkaApp.Tests.Serialization;

/// <summary>
/// Тесты сериализации JSON телеметрии (TelemetryMessage) и OrderMessage (Protobuf),
/// реестра SerializerRegistry (reflection-скан, Resolve, ошибки),
/// дефолтов SerializationFormat в ProducerOptions/ConsumerOptions
/// и биндинга из конфига.
/// </summary>
public class SerializationTests
{
    // -------------------------------------------------------------------------
    // Вспомогательные объекты
    // -------------------------------------------------------------------------

    private static readonly SerializationContext AnyContext =
        new(MessageComponentType.Value, "test-topic");

    private static OrderMessage MakeOrder(int id = 42, string desc = "Hello Kafka") =>
        new() { Id = id, Description = desc };

    // -------------------------------------------------------------------------
    // Round-trip: JSON телеметрия
    // -------------------------------------------------------------------------

    [Fact]
    public void JsonSerializer_Deserialize_NiFiContract_PreservesAllFields()
    {
        var serializer = new JsonTelemetryMessageSerializer();
        byte[] payload = System.Text.Encoding.UTF8.GetBytes(
            """{"device_id":17,"spo2":96.5,"heart_rate":78,"device_alarm":true,"ts_ms":1798010400000}""");

        var result = serializer.Deserialize(payload, false, AnyContext);

        Assert.Equal(17, result.DeviceId);
        Assert.Equal(96.5, result.Spo2);
        Assert.Equal(78, result.HeartRate);
        Assert.True(result.DeviceAlarm);
        Assert.Equal(1798010400000L, result.TsMs);
    }

    [Fact]
    public void JsonSerializer_Serialize_WritesSnakeCaseContract()
    {
        var serializer = new JsonTelemetryMessageSerializer();
        var original = new TelemetryMessage
        {
            DeviceId = 17, Spo2 = 96.5, HeartRate = 78, DeviceAlarm = false, TsMs = 1798010400000L
        };

        var bytes = serializer.Serialize(original, AnyContext);

        using var doc = System.Text.Json.JsonDocument.Parse(bytes);
        var root = doc.RootElement;
        Assert.Equal(17, root.GetProperty("device_id").GetInt32());
        Assert.Equal(96.5, root.GetProperty("spo2").GetDouble());
        Assert.Equal(78, root.GetProperty("heart_rate").GetInt32());
        Assert.False(root.GetProperty("device_alarm").GetBoolean());
        Assert.Equal(1798010400000L, root.GetProperty("ts_ms").GetInt64());
        Assert.Equal(5, root.EnumerateObject().Count());
    }

    [Fact]
    public void JsonSerializer_RoundTrip_PreservesAllFields()
    {
        var serializer = new JsonTelemetryMessageSerializer();
        var original = new TelemetryMessage
        {
            DeviceId = 17, Spo2 = 88.4, HeartRate = 142, DeviceAlarm = true, TsMs = 1798010400123L
        };

        var bytes = serializer.Serialize(original, AnyContext);
        var restored = serializer.Deserialize(bytes, false, AnyContext);

        Assert.Equal(original.DeviceId, restored.DeviceId);
        Assert.Equal(original.Spo2, restored.Spo2);
        Assert.Equal(original.HeartRate, restored.HeartRate);
        Assert.Equal(original.DeviceAlarm, restored.DeviceAlarm);
        Assert.Equal(original.TsMs, restored.TsMs);
    }

    [Fact]
    public void JsonSerializer_Deserialize_Null_ReturnsDefault()
    {
        var serializer = new JsonTelemetryMessageSerializer();
        var result = serializer.Deserialize(default, true, AnyContext);

        Assert.NotNull(result);
        Assert.Equal(0, result.DeviceId);
        Assert.False(result.DeviceAlarm);
        Assert.Equal(0L, result.TsMs);
    }

    [Fact]
    public void JsonSerializer_Deserialize_EmptyPayload_Throws()
    {
        // Пустой payload — не валидный JSON: не маскируем битое сообщение дефолтом.
        var serializer = new JsonTelemetryMessageSerializer();

        Assert.Throws<InvalidDataException>(() =>
            serializer.Deserialize(ReadOnlySpan<byte>.Empty, false, AnyContext));
    }

    // -------------------------------------------------------------------------
    // Round-trip: Protobuf
    // -------------------------------------------------------------------------

    [Fact]
    public void ProtobufSerializer_RoundTrip_PreservesAllFields()
    {
        var serializer = new ProtobufOrderMessageSerializer();
        var original = MakeOrder(99, "Protobuf order description");

        var bytes = serializer.Serialize(original, AnyContext);
        var restored = serializer.Deserialize(bytes, false, AnyContext);

        Assert.Equal(original.Id, restored.Id);
        Assert.Equal(original.Description, restored.Description);
    }

    [Fact]
    public void ProtobufSerializer_RoundTrip_ZeroId_PreservesDescription()
    {
        var serializer = new ProtobufOrderMessageSerializer();
        var original = MakeOrder(0, "Zero-id protobuf");

        var bytes = serializer.Serialize(original, AnyContext);
        var restored = serializer.Deserialize(bytes, false, AnyContext);

        // id=0 — default value in protobuf, may not be encoded; Description должно сохраниться
        Assert.Equal("Zero-id protobuf", restored.Description);
    }

    [Fact]
    public void ProtobufSerializer_Deserialize_Null_ReturnsDefault()
    {
        var serializer = new ProtobufOrderMessageSerializer();
        var result = serializer.Deserialize(default, true, AnyContext);

        Assert.NotNull(result);
        Assert.Equal(0, result.Id);
        Assert.Equal(string.Empty, result.Description);
    }

    [Fact]
    public void ProtobufSerializer_Deserialize_EmptyPayload_ReturnsDefault()
    {
        // Пустой payload — легальный protobuf (все поля по умолчанию).
        var serializer = new ProtobufOrderMessageSerializer();
        var result = serializer.Deserialize(ReadOnlySpan<byte>.Empty, false, AnyContext);

        Assert.NotNull(result);
        Assert.Equal(0, result.Id);
        Assert.Equal(string.Empty, result.Description);
    }

    [Fact]
    public void ProtobufSerializer_Serialize_ProducesNonEmptyBytes()
    {
        var serializer = new ProtobufOrderMessageSerializer();
        var bytes = serializer.Serialize(MakeOrder(1, "test"), AnyContext);

        Assert.NotNull(bytes);
        Assert.NotEmpty(bytes);
    }

    // -------------------------------------------------------------------------
    // SerializerRegistry: reflection-скан и Resolve
    // -------------------------------------------------------------------------

    [Fact]
    public void SerializerRegistry_ContainsBothFormats()
    {
        var registry = new SerializerRegistry();

        // Оба формата должны быть зарегистрированы после скана
        var json = registry.Resolve(SerializationFormat.Json);
        var proto = registry.Resolve(SerializationFormat.Protobuf);

        Assert.NotNull(json);
        Assert.NotNull(proto);
    }

    [Fact]
    public void SerializerRegistry_Resolve_Json_ReturnsJsonSerializer()
    {
        var registry = new SerializerRegistry();
        var serializer = registry.Resolve(SerializationFormat.Json);

        Assert.IsType<JsonTelemetryMessageSerializer>(serializer);
        Assert.Same(serializer, registry.Resolve<TelemetryMessage>(SerializationFormat.Json));
    }

    [Fact]
    public void SerializerRegistry_Resolve_Protobuf_ReturnsProtobufSerializer()
    {
        var registry = new SerializerRegistry();
        var serializer = registry.Resolve(SerializationFormat.Protobuf);

        Assert.IsType<ProtobufOrderMessageSerializer>(serializer);
    }

    [Fact]
    public void SerializerRegistry_Resolve_Json_HasCorrectAttribute()
    {
        var registry = new SerializerRegistry();
        var serializer = registry.Resolve(SerializationFormat.Json);

        var attr = serializer.GetType()
            .GetCustomAttributes(typeof(MessageSerializerAttribute), false)
            .Cast<MessageSerializerAttribute>()
            .FirstOrDefault();

        Assert.NotNull(attr);
        Assert.Equal(SerializationFormat.Json, attr.Format);
    }

    [Fact]
    public void SerializerRegistry_Resolve_Protobuf_HasCorrectAttribute()
    {
        var registry = new SerializerRegistry();
        var serializer = registry.Resolve(SerializationFormat.Protobuf);

        var attr = serializer.GetType()
            .GetCustomAttributes(typeof(MessageSerializerAttribute), false)
            .Cast<MessageSerializerAttribute>()
            .FirstOrDefault();

        Assert.NotNull(attr);
        Assert.Equal(SerializationFormat.Protobuf, attr.Format);
    }

    [Fact]
    public void SerializerRegistry_Resolve_UnknownFormat_ThrowsInvalidOperation()
    {
        // Используем значение enum, которого нет в реестре.
        // Кастуем int в enum, чтобы получить несуществующее значение.
        var registry = new SerializerRegistry();
        var unknownFormat = (SerializationFormat)999;

        var ex = Assert.Throws<InvalidOperationException>(() => registry.Resolve(unknownFormat));
        Assert.Contains("999", ex.Message);
    }

    // -------------------------------------------------------------------------
    // Дефолты SerializationFormat в options
    // -------------------------------------------------------------------------

    [Fact]
    public void ProducerOptions_SerializationFormat_DefaultIsJson()
    {
        var opts = new ProducerOptions();
        Assert.Equal(SerializationFormat.Json, opts.SerializationFormat);
    }

    [Fact]
    public void ConsumerOptions_SerializationFormat_DefaultIsJson()
    {
        var opts = new ConsumerOptions();
        Assert.Equal(SerializationFormat.Json, opts.SerializationFormat);
    }

    // -------------------------------------------------------------------------
    // Биндинг SerializationFormat из конфигурации
    // -------------------------------------------------------------------------

    private static IConfiguration BuildConfiguration(string json)
    {
        var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(json));
        return new ConfigurationBuilder()
            .AddJsonStream(stream)
            .Build();
    }

    [Theory]
    [InlineData("Json", SerializationFormat.Json)]
    [InlineData("json", SerializationFormat.Json)]
    [InlineData("JSON", SerializationFormat.Json)]
    [InlineData("Protobuf", SerializationFormat.Protobuf)]
    [InlineData("protobuf", SerializationFormat.Protobuf)]
    [InlineData("PROTOBUF", SerializationFormat.Protobuf)]
    public void ProducerOptions_SerializationFormat_BindsFromStringCaseInsensitive(
        string jsonValue, SerializationFormat expected)
    {
        var json = $$"""
            {
              "Producers": [
                {
                  "Name": "p1",
                  "Topic": "orders",
                  "Enabled": true,
                  "SerializationFormat": "{{jsonValue}}"
                }
              ]
            }
            """;

        var cfg = BuildConfiguration(json);
        var list = cfg.GetSection("Producers").Get<List<ProducerOptions>>();

        Assert.NotNull(list);
        Assert.Single(list);
        Assert.Equal(expected, list[0].SerializationFormat);
    }

    [Theory]
    [InlineData("Json", SerializationFormat.Json)]
    [InlineData("json", SerializationFormat.Json)]
    [InlineData("JSON", SerializationFormat.Json)]
    [InlineData("Protobuf", SerializationFormat.Protobuf)]
    [InlineData("protobuf", SerializationFormat.Protobuf)]
    [InlineData("PROTOBUF", SerializationFormat.Protobuf)]
    public void ConsumerOptions_SerializationFormat_BindsFromStringCaseInsensitive(
        string jsonValue, SerializationFormat expected)
    {
        var json = $$"""
            {
              "Consumers": [
                {
                  "Name": "c1",
                  "Topic": "orders",
                  "GroupId": "g",
                  "Enabled": true,
                  "AutoOffsetReset": "Earliest",
                  "CommitMode": "Manual",
                  "SerializationFormat": "{{jsonValue}}"
                }
              ]
            }
            """;

        var cfg = BuildConfiguration(json);
        var list = cfg.GetSection("Consumers").Get<List<ConsumerOptions>>();

        Assert.NotNull(list);
        Assert.Single(list);
        Assert.Equal(expected, list[0].SerializationFormat);
    }

    [Fact]
    public void ProducerOptions_SerializationFormat_AbsentInJson_UsesJsonDefault()
    {
        const string json = """
            {
              "Producers": [
                { "Name": "p1", "Topic": "orders", "Enabled": true }
              ]
            }
            """;

        var cfg = BuildConfiguration(json);
        var list = cfg.GetSection("Producers").Get<List<ProducerOptions>>();

        Assert.NotNull(list);
        Assert.Single(list);
        Assert.Equal(SerializationFormat.Json, list[0].SerializationFormat);
    }

    [Fact]
    public void ConsumerOptions_SerializationFormat_AbsentInJson_UsesJsonDefault()
    {
        const string json = """
            {
              "Consumers": [
                {
                  "Name": "c1", "Topic": "orders", "GroupId": "g",
                  "Enabled": true, "AutoOffsetReset": "Earliest", "CommitMode": "Manual"
                }
              ]
            }
            """;

        var cfg = BuildConfiguration(json);
        var list = cfg.GetSection("Consumers").Get<List<ConsumerOptions>>();

        Assert.NotNull(list);
        Assert.Single(list);
        Assert.Equal(SerializationFormat.Json, list[0].SerializationFormat);
    }
}
