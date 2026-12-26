// Copyright © Erickson Lopez. MIT License.
using System;
using System.IO;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level03_RealWorldUseCases : ILevel
{
    public int LevelNumber => 3;

    public string Title => "Real-World Domain Scenarios";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 3 — Real-World Domain Scenarios",
            "Financial protection with ExecuteWithLockAsync<T>, webhook deduplication, and AcquireAllAsync.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_usecases_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            var services = new ServiceCollection();
            services.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));
            services.AddSqliteDistributedLock(connectionString);

            await using var sp = services.BuildServiceProvider();
            var lockProvider = sp.GetRequiredService<IDistributedLockProvider>();

            var storage = new SimulatedStorage();
            const string accountId = "ACC-98765";
            storage.SetBalance(accountId, 500.00m);

            ConsoleUi.PrintInfo($"Initial balance for account {accountId}: ${storage.GetBalance(accountId)}");

            // USE CASE 1: FINANCIAL DEBIT PROTECTED WITH ExecuteWithLockAsync<T>
            var debitResult = await lockProvider.ExecuteWithLockAsync(
                $"accounts:debit:{accountId}",
                async ct =>
                {
                    var currentBalance = storage.GetBalance(accountId);
                    const decimal debitAmount = 150.00m;

                    if (currentBalance >= debitAmount)
                    {
                        await Task.Delay(25, ct);
                        storage.SetBalance(accountId, currentBalance - debitAmount);
                        return storage.GetBalance(accountId);
                    }

                    throw new InvalidOperationException("Insufficient funds.");
                });

            if (debitResult.IsSuccess)
            {
                ConsoleUi.PrintSuccess($"Debit processed atomically. New balance: ${debitResult.Value}");
            }

            // USE CASE 2: WEBHOOK DEDUPLICATION
            const string webhookEventId = "evt_payment_intent_999";
            ConsoleUi.PrintInfo($"Simulating concurrent webhook reception '{webhookEventId}' across 2 workers...");

            var worker1Task = Task.Run(async () =>
                await lockProvider.ExecuteWithLockAsync(
                    $"webhooks:{webhookEventId}",
                    async ct =>
                    {
                        await Task.Delay(80, ct);
                        return "Processed by Worker 1";
                    }));

            var worker2Task = Task.Run(async () =>
            {
                await Task.Delay(15);
                return await lockProvider.ExecuteWithLockAsync(
                    $"webhooks:{webhookEventId}",
                    ct => Task.FromResult("Processed by Worker 2"));
            });

            var results = await Task.WhenAll(worker1Task, worker2Task);
            ConsoleUi.PrintInfo($"Worker 1: {(results[0].IsSuccess ? results[0].Value : results[0].Error.Code)}");
            ConsoleUi.PrintInfo($"Worker 2: {(results[1].IsSuccess ? results[1].Value : results[1].Error.Code)}");

            // USE CASE 3: MULTI-RESOURCE CANONICAL LOCKING WITH AcquireAllAsync (DEADLOCK PREVENTION)
            var transferAccounts = new[] { "accounts:transfer:ACC-200", "accounts:transfer:ACC-100" };

            var compositeResult = await lockProvider.AcquireAllAsync(transferAccounts);
            if (compositeResult.IsSuccess)
            {
                await using (compositeResult.Value)
                {
                    ConsoleUi.PrintSuccess($"Acquired composite handle '{compositeResult.Value.ResourceId}' (LockId={compositeResult.Value.LockId}, FencingToken={compositeResult.Value.FencingToken}).");
                }
            }

            var boundedCompositeResult = await lockProvider.AcquireAllAsync(
                transferAccounts,
                TimeSpan.FromSeconds(2));
            if (boundedCompositeResult.IsSuccess)
            {
                await using (boundedCompositeResult.Value)
                {
                    ConsoleUi.PrintSuccess($"Acquired bounded composite handle '{boundedCompositeResult.Value.ResourceId}' within 2s budget.");
                }
            }
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }
}
