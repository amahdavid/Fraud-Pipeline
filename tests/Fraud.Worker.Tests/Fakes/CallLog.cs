// Shared record of which fake was called in which order (e.g. "publish" before "mark").
namespace Fraud.Worker.Tests.Fakes;

public sealed class CallLog
{
    private readonly List<string> _calls = [];
    public IReadOnlyList<string> Calls { get { lock (_calls) return _calls.ToList(); } }
    public void Add(string call) { lock (_calls) _calls.Add(call); }
}
