namespace Bussig.Quartz;

/// <summary>
/// Holds the recurring job registrations so the runtime Quartz job can look up
/// its definition (message factory / handler type) by name. Registered as a
/// singleton because delegates and types cannot be stored in a Quartz JobDataMap.
/// </summary>
public sealed class RecurringJobRegistry
{
    private readonly Dictionary<string, RecurringJobRegistration> _registrations;

    public RecurringJobRegistry(IEnumerable<RecurringJobRegistration> registrations)
    {
        _registrations = registrations.ToDictionary(r => r.Name, StringComparer.Ordinal);
    }

    public IReadOnlyCollection<RecurringJobRegistration> Registrations => _registrations.Values;

    public bool TryGet(string name, out RecurringJobRegistration registration) =>
        _registrations.TryGetValue(name, out registration!);
}
