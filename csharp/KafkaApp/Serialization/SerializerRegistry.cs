using System.Reflection;
using KafkaApp.Configuration;

namespace KafkaApp.Serialization;

/// <summary>
/// Реестр сериализаторов сообщений.
/// </summary>
public sealed class SerializerRegistry
{
    private readonly IReadOnlyDictionary<SerializationFormat, IMessageSerializer> _serializers;
    public SerializerRegistry(Assembly? assembly = null)
    {
        var asm = assembly ?? Assembly.GetAssembly(typeof(SerializerRegistry))
            ?? throw new InvalidOperationException("Cannot determine assembly for serializer discovery.");

        var map = new Dictionary<SerializationFormat, IMessageSerializer>();

        foreach (var type in asm.GetTypes())
        {
            var attr = type.GetCustomAttribute<MessageSerializerAttribute>();
            if (attr is null)
                continue;

            if (!typeof(IMessageSerializer).IsAssignableFrom(type))
                throw new InvalidOperationException(
                    $"Type '{type.FullName}' has [{nameof(MessageSerializerAttribute)}] but does not implement {nameof(IMessageSerializer)}.");

            var instance = (IMessageSerializer)(Activator.CreateInstance(type)
                ?? throw new InvalidOperationException($"Cannot create instance of '{type.FullName}'."));

            if (!map.TryAdd(attr.Format, instance))
                throw new InvalidOperationException($"Duplicate serializer for format '{attr.Format}'.");
        }

        if (map.Count == 0)
            throw new InvalidOperationException(
                "No serializers found in assembly. Add classes with [MessageSerializer(...)] attribute.");

        _serializers = map;
    }

    public IMessageSerializer<T> Resolve<T>(SerializationFormat format) =>
        Resolve(format) as IMessageSerializer<T>
        ?? throw new InvalidOperationException($"Format '{format}' does not support {typeof(T).Name}.");

    public IMessageSerializer Resolve(SerializationFormat format)
    {
        if (_serializers.TryGetValue(format, out var serializer))
            return serializer;

        var registered = string.Join(", ", _serializers.Keys);
        throw new InvalidOperationException(
            $"No serializer registered for format '{format}'. Registered: {registered}.");
    }
}
