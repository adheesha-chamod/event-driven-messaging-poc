namespace Messaging.CloudEvents;

/// <summary>The event classes this service publishes or receives, by CloudEvents type.</summary>
internal sealed class EventTypes
{
    private readonly Dictionary<string, Type> _byName = new();
    private readonly Dictionary<Type, string> _byType = new();

    public EventTypes(IEnumerable<Type> types)
    {
        foreach (var type in types.Distinct())
        {
            var name = CloudEvent.TypeOf(type);
            if (!_byName.TryAdd(name, type))
            {
                throw new InvalidOperationException($"{type.Name} and {_byName[name].Name} have the same event type '{name}'.");
            }

            _byType[type] = name;
        }
    }

    public IReadOnlyDictionary<Type, string> All => _byType;

    public string NameOf(Type type) =>
        _byType.TryGetValue(type, out var name)
            ? name
            : throw new InvalidOperationException($"{type.Name} is not an event this service publishes or receives.");

    public Type TypeOf(string name) =>
        _byName.TryGetValue(name, out var type)
            ? type
            : throw new InvalidOperationException($"No event class has type '{name}'.");
}
