// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using EricksonLopez.DistributedLock.Showcase.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level06_ErrorHandling : ILevel
{
    public int LevelNumber => 6;

    public string Title => "Fault Models & ROP Error Handling";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 6 — Fault Models & ROP Error Handling",
            "Typed error processing via Result<T> and the full DistributedLockErrors catalog.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_errors_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            var services = new ServiceCollection();
            services.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));
            services.AddSqliteDistributedLock(connectionString);

            await using var sp = services.BuildServiceProvider();
            var lockProvider = sp.GetRequiredService<IDistributedLockProvider>();

            const string resource = "errors:demo:resource";

            // ERROR 1: LockAlreadyHeld
            ConsoleUi.PrintInfo("1. Triggering 'DistributedLockErrors.LockAlreadyHeld'...");
            var primaryHandle = await lockProvider.TryAcquireAsync(resource);
            if (primaryHandle.IsSuccess)
            {
                await using (primaryHandle.Value)
                {
                    var secondaryAttempt = await lockProvider.TryAcquireAsync(resource);
                    InspectError(secondaryAttempt.Error, DistributedLockErrors.LockAlreadyHeld);
                }
            }

            // ERROR 2: Timeout
            ConsoleUi.PrintInfo("2. Triggering 'DistributedLockErrors.Timeout'...");
            var blockerHandle = await lockProvider.TryAcquireAsync(resource);
            if (blockerHandle.IsSuccess)
            {
                await using (blockerHandle.Value)
                {
                    var timeoutAttempt = await lockProvider.TryAcquireAsync(resource, TimeSpan.FromMilliseconds(50));
                    InspectError(timeoutAttempt.Error, DistributedLockErrors.Timeout);
                }
            }

            // ERROR 3: Canceled
            ConsoleUi.PrintInfo("3. Triggering 'DistributedLockErrors.Canceled'...");
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var canceledAttempt = await lockProvider.TryAcquireAsync(resource, cts.Token);
            InspectError(canceledAttempt.Error, DistributedLockErrors.Canceled);

            // ERROR 4: LockLost
            ConsoleUi.PrintInfo("4. Inspecting 'DistributedLockErrors.LockLost'...");
            ConsoleUi.PrintMetric("Code", DistributedLockErrors.LockLost.Code);
            ConsoleUi.PrintMetric("Description", DistributedLockErrors.LockLost.Description);

            // ERROR 5: DeadlockVictim (simulated SQLSTATE 40P01)
            ConsoleUi.PrintInfo("5. Triggering 'DistributedLockErrors.DeadlockVictim' via simulated SQLSTATE 40P01...");
            Func<DbConnection> deadlockConnFactory = () => new LocalDbConnection(
                scalarHandler: (_, _) => throw new SimulatedDeadlockDbException());
            var pgDeadlockProvider = new PostgresDistributedLockProvider(
                deadlockConnFactory,
                NullLogger<PostgresDistributedLockProvider>.Instance);
            var deadlockAttempt = await pgDeadlockProvider.TryAcquireAsync(resource);
            InspectError(deadlockAttempt.Error, DistributedLockErrors.DeadlockVictim);
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }

    private static void InspectError(EricksonLopez.Result.Error actualError, EricksonLopez.Result.Error expectedError)
    {
        if (actualError == expectedError)
        {
            ConsoleUi.PrintSuccess($"Exact match: '{actualError.Code}' == '{expectedError.Code}'");
            ConsoleUi.PrintInfo($"Description: {actualError.Description}");
        }
        else
        {
            throw new InvalidOperationException($"Error mismatch: Expected '{expectedError.Code}', received '{actualError.Code}'.");
        }
    }

    private sealed class SimulatedDeadlockDbException : DbException
    {
        public SimulatedDeadlockDbException() : base("deadlock detected (SQLSTATE 40P01)")
        {
        }

        public override string SqlState => "40P01";
    }
}
