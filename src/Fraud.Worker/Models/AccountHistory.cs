// What the fraud rules need to know about an account's past.
namespace Fraud.Worker.Models;

/// <summary>
/// What the rules need to know about an account's past, not counting the transaction being checked.
/// </summary>
/// <param name="TransactionsInWindow">Other transactions in the velocity window ending at this one.</param>
/// <param name="LastCountry">Country of the most recent other transaction at or before this one, if any.</param>
public sealed record AccountHistory(int TransactionsInWindow, string? LastCountry);
