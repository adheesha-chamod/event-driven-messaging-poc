namespace Contracts;

/// <summary>
/// The event's CloudEvents "type": its name on the wire, independent of the .NET
/// type name. A breaking change to an event needs a new type (for example
/// booking.confirmed.v2); adding optional fields does not.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class EventTypeAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}
