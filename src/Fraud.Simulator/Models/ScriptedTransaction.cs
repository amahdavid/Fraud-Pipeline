// One transaction in the simulator's script, with the rules it should trigger.
using Fraud.Contracts.Models;

namespace Fraud.Simulator.Models;

/// <param name="ExpectedRules">Rule names the worker should flag this transaction with (empty = none).</param>
public sealed record ScriptedTransaction(Transaction Transaction, string[] ExpectedRules);
