// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

/// <summary>
/// Multi-process distributed verification suite executing independent OS child processes against a shared
/// physical SQLite WAL database and validating the recorded execution history with a Sweep-Line Linearizability Checker.
/// </summary>
[Trait("Category", "Integration")]
public sealed class MultiProcessLinearizabilityTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public MultiProcessLinearizabilityTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"eldl_mp_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "multiprocess_locks.db");

        using var conn = new SqliteConnection($"Data Source={_dbPath};Mode=ReadWriteCreate");
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;";
        cmd.ExecuteNonQuery();
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            // Ignore OS file handle cleanup lag
        }
    }

    [Fact]
    public async Task MultiProcessContention_FourChildProcesses_SatisfySweepLineMutualExclusionAndFencingMonotonicity()
    {
        var workerDll = ResolveWorkerEntryAssemblyPath();
        File.Exists(workerDll).Should().BeTrue($"Compiled worker harness must exist at '{workerDll}'");

        const int workerCount = 4;
        const int iterationsPerWorker = 10;
        const string resourceId = "mp:linearizability:ledger-account-1";

        var processes = new List<Process>(workerCount);
        var workerFiles = new List<string>(workerCount);

        for (var w = 0; w < workerCount; w++)
        {
            var workerId = $"worker-{w + 1}";
            var outPath = Path.Combine(_tempDir, $"{workerId}.jsonl");
            workerFiles.Add(outPath);

            var psi = CreateDotnetProcessStartInfo(
                workerDll,
                "--sqlite-worker",
                _dbPath,
                workerId,
                resourceId,
                iterationsPerWorker.ToString(System.Globalization.CultureInfo.InvariantCulture),
                outPath);

            var proc = Process.Start(psi);
            proc.Should().NotBeNull();
            processes.Add(proc!);
        }

        foreach (var proc in processes)
        {
            await proc.WaitForExitAsync();
            var stderr = await proc.StandardError.ReadToEndAsync();
            proc.ExitCode.Should().Be(0, $"Child worker process PID {proc.Id} failed: {stderr}");
            proc.Dispose();
        }

        // Merge all worker JSONL histories in chronological order
        var records = new List<HistoryRecord>();
        var rawLines = new List<string>();

        foreach (var file in workerFiles)
        {
            File.Exists(file).Should().BeTrue();
            var lines = await File.ReadAllLinesAsync(file);
            foreach (var line in lines)
            {
                if (string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                rawLines.Add(line);
                using var doc = JsonDocument.Parse(line);
                var root = doc.RootElement;
                records.Add(new HistoryRecord(
                    Worker: root.GetProperty("worker").GetString()!,
                    Pid: root.GetProperty("pid").GetInt32(),
                    Iter: root.GetProperty("iter").GetInt32(),
                    Status: root.GetProperty("status").GetString()!,
                    FencingToken: root.GetProperty("fencing_token").ValueKind == JsonValueKind.Number
                        ? root.GetProperty("fencing_token").GetInt64()
                        : null,
                    InvokeTicks: root.GetProperty("invoke_utc_ticks").GetInt64(),
                    AcquiredTicks: root.GetProperty("acquired_utc_ticks").ValueKind == JsonValueKind.Number
                        ? root.GetProperty("acquired_utc_ticks").GetInt64()
                        : null,
                    ReleaseStartTicks: root.GetProperty("release_start_utc_ticks").ValueKind == JsonValueKind.Number
                        ? root.GetProperty("release_start_utc_ticks").GetInt64()
                        : null,
                    ReleasedTicks: root.GetProperty("released_utc_ticks").GetInt64()));
            }
        }

        // Persist linearizability execution history in temporary test artifact directory
        TryPersistExecutionHistoryArtifact(rawLines);

        // Verify distinct OS PIDs participated
        var distinctPids = records.Select(r => r.Pid).Distinct().ToList();
        distinctPids.Count.Should().Be(workerCount, "Each worker must execute in an isolated OS process");

        var acquired = records.Where(r => r.Status == "acquired").ToList();
        acquired.Count.Should().Be(workerCount * iterationsPerWorker, "All bounded multi-process acquisitions should succeed within 10s budget");

        // 1. Sweep-Line Mutual Exclusion Check over strict critical-section hold intervals [AcquiredTicks, ReleaseStartTicks]
        // Note: AcquiredTicks occurs strictly AFTER lock grant, and ReleaseStartTicks occurs strictly BEFORE unlock begins.
        // Therefore, if two processes ever held the lock simultaneously, their [AcquiredTicks, ReleaseStartTicks] intervals MUST overlap.
        var events = new List<(long Ticks, int Delta, long Token, int Pid)>(acquired.Count * 2);
        foreach (var rec in acquired)
        {
            rec.AcquiredTicks.Should().NotBeNull();
            rec.ReleaseStartTicks.Should().NotBeNull();
            rec.FencingToken.Should().NotBeNull();
            rec.ReleaseStartTicks!.Value.Should().BeGreaterThanOrEqualTo(rec.AcquiredTicks!.Value);

            events.Add((rec.AcquiredTicks.Value, +1, rec.FencingToken!.Value, rec.Pid));
            events.Add((rec.ReleaseStartTicks.Value, -1, rec.FencingToken.Value, rec.Pid));
        }

        // Sort releases (-1) before acquisitions (+1) at identical tick boundary
        events.Sort(static (a, b) =>
        {
            var cmp = a.Ticks.CompareTo(b.Ticks);
            return cmp != 0 ? cmp : a.Delta.CompareTo(b.Delta);
        });

        var activeHolders = 0;
        var maxConcurrentHolders = 0;
        foreach (var ev in events)
        {
            activeHolders += ev.Delta;
            if (activeHolders > maxConcurrentHolders)
            {
                maxConcurrentHolders = activeHolders;
            }

            activeHolders.Should().BeLessThanOrEqualTo(1,
                $"Sweep-line checker detected mutual exclusion violation (concurrent holders = {activeHolders}) at tick {ev.Ticks}");
        }

        maxConcurrentHolders.Should().Be(1);

        // 2. Strict Monotonicity & Uniqueness of Fencing Tokens across chronological acquisitions
        var orderedByGrant = acquired.OrderBy(r => r.AcquiredTicks!.Value).ToList();
        var uniqueTokens = orderedByGrant.Select(r => r.FencingToken!.Value).Distinct().Count();
        uniqueTokens.Should().Be(orderedByGrant.Count, "Every acquisition across all OS processes must receive a unique FencingToken");

        for (var i = 1; i < orderedByGrant.Count; i++)
        {
            // If acquisition i invoked strictly after acquisition i-1 released, its fencing token MUST be strictly greater
            if (orderedByGrant[i].InvokeTicks > orderedByGrant[i - 1].ReleasedTicks)
            {
                orderedByGrant[i].FencingToken!.Value.Should().BeGreaterThan(
                    orderedByGrant[i - 1].FencingToken!.Value,
                    "Linearizable real-time order requires strictly increasing FencingTokens across non-overlapping acquisitions");
            }
        }
    }

    [Fact]
    public async Task MultiProcessAbruptCrash_RealChildProcessExitsWithoutDispose_SurvivorReclaimsWithHigherFencingToken()
    {
        var workerDll = ResolveWorkerEntryAssemblyPath();
        var markerFile = Path.Combine(_tempDir, "crashed_holder.txt");
        const string resourceId = "mp:crash:abrupt-exit";

        var psi = CreateDotnetProcessStartInfo(
            workerDll,
            "--sqlite-crash-worker",
            _dbPath,
            resourceId,
            markerFile);

        using (var crashProc = Process.Start(psi)!)
        {
            await crashProc.WaitForExitAsync();
            crashProc.ExitCode.Should().Be(0);
        }

        File.Exists(markerFile).Should().BeTrue();
        var parts = (await File.ReadAllTextAsync(markerFile)).Split(':');
        var crashedPid = int.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture);
        var crashedToken = long.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture);
        crashedPid.Should().NotBe(Environment.ProcessId);

        using var survivorProvider = new SqliteDistributedLockProvider(
            () => new SqliteConnection($"Data Source={_dbPath};Mode=ReadWriteCreate"),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions
            {
                LockTtl = TimeSpan.FromSeconds(10),
                RetryInterval = TimeSpan.FromMilliseconds(25),
                MaxRetryInterval = TimeSpan.FromMilliseconds(100)
            });

        // Bounded wait reclaims the 600ms orphaned lease automatically once expired
        var reclaimed = await survivorProvider.TryAcquireHandleAsync(resourceId, TimeSpan.FromSeconds(3));
        reclaimed.IsSuccess.Should().BeTrue();
        reclaimed.Value.FencingToken.Should().BeGreaterThan(crashedToken);
        await reclaimed.Value.DisposeAsync();
    }

    private static string ResolveWorkerEntryAssemblyPath()
    {
        // Locate compiled AotSmokeTest.dll matching the current configuration and TFM
        var baseDir = AppContext.BaseDirectory;
        var tfmDir = new DirectoryInfo(baseDir);
        var tfm = tfmDir.Name;
        var config = tfmDir.Parent?.Name ?? "Release";
        var testsRoot = tfmDir.Parent?.Parent?.Parent?.Parent?.FullName
            ?? Path.GetFullPath(Path.Combine(baseDir, "..", "..", "..", ".."));

        var candidate = Path.Combine(
            testsRoot,
            "EricksonLopez.DistributedLock.AotSmokeTest",
            "bin",
            config,
            tfm,
            "EricksonLopez.DistributedLock.AotSmokeTest.dll");

        if (File.Exists(candidate))
        {
            return candidate;
        }

        // Fallback to net10.0 Release binary
        return Path.Combine(
            testsRoot,
            "EricksonLopez.DistributedLock.AotSmokeTest",
            "bin",
            config,
            "net10.0",
            "EricksonLopez.DistributedLock.AotSmokeTest.dll");
    }

    private static ProcessStartInfo CreateDotnetProcessStartInfo(string dllPath, params string[] workerArgs)
    {
        var dotnetExe = Environment.ProcessPath;
        if (string.IsNullOrWhiteSpace(dotnetExe) || !dotnetExe.EndsWith("dotnet.exe", StringComparison.OrdinalIgnoreCase) && !dotnetExe.EndsWith("dotnet", StringComparison.OrdinalIgnoreCase))
        {
            dotnetExe = "dotnet";
        }

        var psi = new ProcessStartInfo(dotnetExe)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };

        psi.ArgumentList.Add(dllPath);
        foreach (var arg in workerArgs)
        {
            psi.ArgumentList.Add(arg);
        }

        return psi;
    }

    private static void TryPersistExecutionHistoryArtifact(List<string> rawLines)
    {
        try
        {
            var evidenceDir = Path.Combine(Path.GetTempPath(), "EricksonLopez.DistributedLock.IntegrationTests", "chaos-histories");
            Directory.CreateDirectory(evidenceDir);
            File.WriteAllLines(Path.Combine(evidenceDir, "sqlite-multiprocess-history.jsonl"), rawLines);
        }
        catch
        {
            // Best-effort artifact persistence
        }
    }

    private sealed record HistoryRecord(
        string Worker,
        int Pid,
        int Iter,
        string Status,
        long? FencingToken,
        long InvokeTicks,
        long? AcquiredTicks,
        long? ReleaseStartTicks,
        long ReleasedTicks);
}
