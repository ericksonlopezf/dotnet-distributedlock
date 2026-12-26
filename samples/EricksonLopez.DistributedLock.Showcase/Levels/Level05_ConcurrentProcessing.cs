// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level05_ConcurrentProcessing : ILevel
{
    public int LevelNumber => 5;

    public string Title => "Concurrent Processing, Contention & Cancellation";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 5 — Concurrent Processing and Contention",
            "10 concurrent workers competing for a single resource with bounded timeouts and jittered backoff.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_concurrency_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            var services = new ServiceCollection();
            services.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));
            services.AddSqliteDistributedLock(connectionString, o =>
            {
                o.RetryInterval = TimeSpan.FromMilliseconds(20);
                o.MaxRetryInterval = TimeSpan.FromMilliseconds(150);
                o.BackoffJitter = true;
            });

            await using var sp = services.BuildServiceProvider();
            var lockProvider = sp.GetRequiredService<IDistributedLockProvider>();

            const string hotResource = "inventory:reserve:SKU-4040";
            const int totalWorkers = 10;
            var activeHoldersCount = 0;
            var maxObservedConcurrency = 0;
            var successfulAcquisitions = 0;
            var timedOutAcquisitions = 0;
            var gate = new object();

            var sw = Stopwatch.StartNew();
            var tasks = new List<Task>(totalWorkers);

            for (var i = 1; i <= totalWorkers; i++)
            {
                var workerId = i;
                tasks.Add(Task.Run(async () =>
                {
                    var result = await lockProvider.TryAcquireAsync(hotResource, TimeSpan.FromMilliseconds(350));
                    if (result.IsSuccess)
                    {
                        await using (result.Value)
                        {
                            var current = Interlocked.Increment(ref activeHoldersCount);
                            lock (gate)
                            {
                                if (current > maxObservedConcurrency)
                                {
                                    maxObservedConcurrency = current;
                                }
                            }

                            await Task.Delay(35);
                            Interlocked.Decrement(ref activeHoldersCount);
                            Interlocked.Increment(ref successfulAcquisitions);
                            ConsoleUi.PrintInfo($"Worker #{workerId} completed work safely.");
                        }
                    }
                    else
                    {
                        Interlocked.Increment(ref timedOutAcquisitions);
                    }
                }));
            }

            await Task.WhenAll(tasks);
            sw.Stop();

            ConsoleUi.PrintMetric("Total execution time", sw.ElapsedMilliseconds, "ms");
            ConsoleUi.PrintMetric("Successful workers", successfulAcquisitions);
            ConsoleUi.PrintMetric("Timed out workers", timedOutAcquisitions);
            ConsoleUi.PrintMetric("Max observed concurrency in critical section", maxObservedConcurrency);

            if (maxObservedConcurrency != 1)
            {
                throw new InvalidOperationException($"Mutual exclusion violated: maxObservedConcurrency={maxObservedConcurrency}");
            }

            ConsoleUi.PrintSuccess("PERFECT MUTUAL EXCLUSION: Never more than 1 worker inside critical section.");
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }
}
