// Copyright © Erickson Lopez. MIT License.
using System;
using System.IO;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level01_QuickStart : ILevel
{
    public int LevelNumber => 1;

    public string Title => "Quick Start & DI Registration";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 1 — Quick Start",
            "Minimal configuration, Dependency Injection, and baseline mutual exclusion lifecycle.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_quickstart_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            // 1. Configure Dependency Injection container
            var services = new ServiceCollection();
            services.AddLogging(builder => builder.AddConsole().SetMinimumLevel(LogLevel.Warning));

            // Register SQLite lock provider via official extension
            services.AddSqliteDistributedLock(connectionString);

            await using var serviceProvider = services.BuildServiceProvider();

            // 2. Resolve IDistributedLockProvider
            var lockProvider = serviceProvider.GetRequiredService<IDistributedLockProvider>();
            ConsoleUi.PrintInfo($"Resolved provider: {lockProvider.GetType().Name}");

            const string resourceKey = "orders:process:1001";

            // 3. First acquisition attempt (Successful)
            ConsoleUi.PrintInfo($"Attempting to acquire lock for '{resourceKey}'...");
            var acquisitionResult = await lockProvider.TryAcquireAsync(resourceKey);

            if (acquisitionResult.IsFailure)
            {
                throw new InvalidOperationException($"Unexpected failure acquiring initial lock: {acquisitionResult.Error.Description}");
            }

            ConsoleUi.PrintSuccess("Lock acquired successfully.");

            // Retain handle inside an 'await using' scope
            await using (acquisitionResult.Value)
            {
                ConsoleUi.PrintInfo("Inside protected critical section.");

                // 4. Attempt to acquire the same resource concurrently from another consumer
                ConsoleUi.PrintInfo("Simulating concurrent collision on the same resource...");
                var collisionResult = await lockProvider.TryAcquireAsync(resourceKey);

                if (!collisionResult.IsFailure || collisionResult.Error != DistributedLockErrors.LockAlreadyHeld)
                {
                    throw new InvalidOperationException("Mutual exclusion invariant violated.");
                }

                ConsoleUi.PrintSuccess($"ROP Verification: Collision returned '{collisionResult.Error.Code}'.");
            }

            ConsoleUi.PrintInfo("Handle released (DisposeAsync completed).");

            // 5. Attempt to acquire again once released
            var reacquireResult = await lockProvider.TryAcquireAsync(resourceKey);
            if (reacquireResult.IsSuccess)
            {
                await using (reacquireResult.Value)
                {
                    ConsoleUi.PrintSuccess("Re-acquisition successful following prior release.");
                }
            }
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }
}
