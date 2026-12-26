// Copyright © Erickson Lopez. MIT License.
using System.Text.Json.Serialization;

namespace EricksonLopez.DistributedLock.Showcase.Support;

public sealed record LockDiagnosticSnapshot(
    string Provider,
    string ResourceId,
    long LockId,
    long? FencingToken,
    string Outcome,
    double ElapsedMs,
    bool HighCardinalityTagsEnabled);

[JsonSourceGenerationOptions(WriteIndented = true, PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(LockDiagnosticSnapshot))]
public partial class ShowcaseJsonContext : JsonSerializerContext
{
}
