// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Showcase.Cookbook;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using EricksonLopez.DistributedLock.Showcase.Levels;

namespace EricksonLopez.DistributedLock.Showcase;

public static class Program
{
    private static readonly ILevel[] Levels =
    [
        new Level00_Conceptual(),
        new Level01_QuickStart(),
        new Level02_FullConfiguration(),
        new Level03_RealWorldUseCases(),
        new Level04_TransactionalIntegration(),
        new Level05_ConcurrentProcessing(),
        new Level06_ErrorHandling(),
        new Level07_HandleLostToken(),
        new Level08_FencingTokensAndCustomization(),
        new Level09_MultiEngineShowcase(),
        new Level10_EnterpriseArchitecture(),
        new Level11_ComprehensiveApiCoverage()
    ];

    public static async Task<int> Main(string[] args)
    {
        ConsoleUi.PrintBanner();

        if (args.Length > 0)
        {
            var arg = args[0].ToLowerInvariant();

            if (arg is "--all" or "-a")
            {
                return await RunAllAsync();
            }

            if (arg is "--level" or "-l" && args.Length > 1 && int.TryParse(args[1], out var level))
            {
                return await RunSingleLevelAsync(level);
            }

            if (arg is "--recipe" or "-r" && args.Length > 1 && int.TryParse(args[1], out var recipe))
            {
                return await RunSingleRecipeAsync(recipe);
            }

            ConsoleUi.PrintError($"Unknown argument: {arg}");
            PrintUsage();
            return 1;
        }

        if (Console.IsInputRedirected)
        {
            ConsoleUi.PrintInfo("Standard input is redirected; running full Showcase suite autonomously (--all).");
            return await RunAllAsync();
        }

        return await RunInteractiveMenuAsync();
    }

    private static void PrintUsage()
    {
        Console.WriteLine("""
        CLI Usage:
          dotnet run --project samples/EricksonLopez.DistributedLock.Showcase -- [options]

        Options:
          --all, -a            Executes all progressive levels (0-11) and recipes automatically in CI mode.
          --level, -l <0-11>   Executes a specific progressive level.
          --recipe, -r <1-12>  Executes a specific practical recipe.
        """);
    }

    private static async Task<int> RunInteractiveMenuAsync()
    {
        while (true)
        {
            if (!Console.IsOutputRedirected)
            {
                Console.WriteLine();
            }

            Console.WriteLine("""
            --------------------------------------------------------------------------------
            SHOWCASE MAIN MENU
            --------------------------------------------------------------------------------
            PROGRESSIVE LEVELS:
              0. Level 00 — Conceptual & Invariant Foundation
              1. Level 01 — Quick Start & DI Registration
              2. Level 02 — Complete Configuration, Options Validation & Native AOT
              3. Level 03 — Real-World Domain Scenarios
              4. Level 04 — Transactional Integration & Advisory Scopes
              5. Level 05 — Concurrent Processing, Contention & Cancellation
              6. Level 06 — Fault Models & ROP Error Handling
              7. Level 07 — HandleLostToken, Validation & Low-Allocation Hashing
              8. Level 08 — Custom Extensibility & Fencing Tokens
              9. Level 09 — Multi-Engine Matrix (All 8 Packages)
             10. Level 10 — Enterprise Reference Architecture (Zero-Reflection AOT Pipeline)
             11. Level 11 — Comprehensive Public API Coverage Gate

            PRACTICAL RECIPES (COOKBOOK):
             12. Recipe 01 — Non-Blocking Immediate Acquisition
             13. Recipe 02 — Bounded Wait with Maximum Timeout
             14. Recipe 03 — Declarative Scope Guard (ExecuteWithLockAsync)
             15. Recipe 04 — Transaction-Bound Advisory Lock (DbTransaction)
             16. Recipe 05 — Proactive Lock Loss Detection in Background Workers
             17. Recipe 06 — Monotonic Fencing Token Validation
             18. Recipe 07 — Real-Time Observability with OpenTelemetry
             19. Recipe 08 — Dynamic Multi-Dialect Switching
             20. Recipe 09 — Declarative Processing with DistributedLockAttribute
             21. Recipe 10 — Graceful Cancellation & Shutdown Handling
             22. Recipe 11 — Blocking Overloads (AcquireAsync/AcquireHandleAsync)
             23. Recipe 12 — Blocking TransactionLockExtensions Overloads

             99. RUN ALL (Full Showcase Suite)
              Q. Quit
            --------------------------------------------------------------------------------
            """);
            Console.Write("Select an option: ");
            var input = Console.ReadLine()?.Trim().ToUpperInvariant();

            if (input is null or "Q" or "QUIT" or "EXIT")
            {
                ConsoleUi.PrintInfo("Exiting Showcase.");
                return 0;
            }

            if (input == "99")
            {
                var exitCode = await RunAllAsync();
                if (exitCode != 0)
                {
                    return exitCode;
                }

                continue;
            }

            if (int.TryParse(input, out var choice))
            {
                if (choice is >= 0 and <= 11)
                {
                    await RunSingleLevelAsync(choice);
                }
                else if (choice is >= 12 and <= 23)
                {
                    await RunSingleRecipeAsync(choice - 11);
                }
                else
                {
                    ConsoleUi.PrintWarning("Invalid option.");
                }
            }
        }
    }

    private static async Task<int> RunAllAsync()
    {
        var totalStopwatch = Stopwatch.StartNew();
        ConsoleUi.PrintHeader("EXECUTING FULL SHOWCASE SUITE",
            "Automated validation and end-to-end demonstration across Levels 00-11 and Recipes 01-12.");

        try
        {
            foreach (var level in Levels)
            {
                var levelSw = Stopwatch.StartNew();
                await level.RunAsync();
                levelSw.Stop();
                ConsoleUi.PrintMetric($"Level {level.LevelNumber:D2} ({level.Title}) duration", levelSw.ElapsedMilliseconds, "ms");
            }

            for (var recipe = 1; recipe <= 12; recipe++)
            {
                var recipeSw = Stopwatch.StartNew();
                var recipeResult = await RunSingleRecipeAsync(recipe);
                if (recipeResult != 0)
                {
                    return recipeResult;
                }

                recipeSw.Stop();
                ConsoleUi.PrintMetric($"Recipe {recipe:D2} duration", recipeSw.ElapsedMilliseconds, "ms");
            }

            totalStopwatch.Stop();
            ConsoleUi.PrintHeader("FINAL SUMMARY",
                $"All {Levels.Length} levels and 12 recipes completed in {totalStopwatch.ElapsedMilliseconds} ms.");
            ConsoleUi.PrintSuccess("SHOWCASE AND EXECUTABLE REFERENCE ARCHITECTURE FULLY VALIDATED.");
            return 0;
        }
        catch (Exception ex)
        {
            totalStopwatch.Stop();
            ConsoleUi.PrintError($"Showcase failed after {totalStopwatch.ElapsedMilliseconds} ms: {ex}");
            return 1;
        }
    }

    private static async Task<int> RunSingleLevelAsync(int levelNumber)
    {
        foreach (var level in Levels)
        {
            if (level.LevelNumber == levelNumber)
            {
                try
                {
                    await level.RunAsync();
                    return 0;
                }
                catch (Exception ex)
                {
                    ConsoleUi.PrintError($"Level {levelNumber} failed: {ex}");
                    return 1;
                }
            }
        }

        ConsoleUi.PrintError($"Level {levelNumber} not implemented.");
        return 1;
    }

    private static async Task<int> RunSingleRecipeAsync(int recipe)
    {
        try
        {
            switch (recipe)
            {
                case 1: await Recipe01_NonBlockingAttempt.RunAsync(); return 0;
                case 2: await Recipe02_BoundedTimeoutRetry.RunAsync(); return 0;
                case 3: await Recipe03_SafeScopeGuard.RunAsync(); return 0;
                case 4: await Recipe04_TransactionalAdvisoryLock.RunAsync(); return 0;
                case 5: await Recipe05_WorkerLossDetection.RunAsync(); return 0;
                case 6: await Recipe06_FencingTokenValidation.RunAsync(); return 0;
                case 7: await Recipe07_OpenTelemetryIntegration.RunAsync(); return 0;
                case 8: await Recipe08_MultiDbDialectSwitching.RunAsync(); return 0;
                case 9: await Recipe09_DeclarativeAttributeProcessor.RunAsync(); return 0;
                case 10: await Recipe10_HandlingCancellationAndShutdown.RunAsync(); return 0;
                case 11: await Recipe11_BlockingAcquireOverloads.RunAsync(); return 0;
                case 12: await Recipe12_TransactionLockBlockingOverloads.RunAsync(); return 0;
                default:
                    ConsoleUi.PrintError($"Recipe {recipe} not implemented.");
                    return 1;
            }
        }
        catch (Exception ex)
        {
            ConsoleUi.PrintError($"Recipe {recipe} failed: {ex}");
            return 1;
        }
    }
}
