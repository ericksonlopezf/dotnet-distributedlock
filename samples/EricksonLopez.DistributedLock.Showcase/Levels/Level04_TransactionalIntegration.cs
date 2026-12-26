// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.IO;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using EricksonLopez.DistributedLock.Showcase.Support;
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level04_TransactionalIntegration : ILevel
{
    public int LevelNumber => 4;

    public string Title => "Transactional Integration & Advisory Scopes";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 4 — Transactional Integration and Scopes",
            "Direct coupling of lock lifecycle to an active ADO.NET transaction (Commit/Rollback).");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_xact_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            await using var connection = new SqliteConnection(connectionString);
            await connection.OpenAsync();

            await using var transaction = await connection.BeginTransactionAsync();
            ConsoleUi.PrintInfo("SQLite database transaction started.");

            const string resourceId = "invoices:generate:INV-2026-001";

            // 1. SQLite IDbTransaction non-blocking acquisition
            var lockResult = await SqliteTransactionLockExtensions.TryAcquireInTransactionAsync(
                (IDbTransaction)transaction,
                resourceId,
                NullLogger.Instance);

            if (lockResult.IsSuccess)
            {
                var handle = lockResult.Value;
                ConsoleUi.PrintMetric("ResourceId", handle.ResourceId);
                ConsoleUi.PrintMetric("LockId", handle.LockId);
                ConsoleUi.PrintMetric("FencingToken", handle.FencingToken ?? 0);

                // Contention check inside same transaction
                var secondLockResult = await SqliteTransactionLockExtensions.TryAcquireInTransactionAsync(
                    (DbTransaction)transaction,
                    resourceId,
                    NullLogger.Instance);

                if (secondLockResult.IsFailure && secondLockResult.Error == DistributedLockErrors.LockAlreadyHeld)
                {
                    ConsoleUi.PrintSuccess("Transactional contention verified: Returned 'DistributedLockErrors.LockAlreadyHeld'.");
                }

                await handle.DisposeAsync();
                await transaction.CommitAsync();
                ConsoleUi.PrintSuccess("SQLite transaction committed and lock released.");
            }

            // 2. PostgreSQL PgBouncer-safe PostgresAdvisoryTransactionLock verification via LocalDbConnection
            const string pgResourceKey = "outbox:partition:shard-03";
            var pgKey = PostgresAdvisoryTransactionLock.ComputeLockKey(pgResourceKey);
            ConsoleUi.PrintMetric("PostgresAdvisoryTransactionLock.ComputeLockKey", pgKey);

            await using var pgLocalConn = new LocalDbConnection();
            await pgLocalConn.OpenAsync();
            await using var pgTx = await pgLocalConn.BeginTransactionAsync();

            var pgTryResult = await PostgresAdvisoryTransactionLock.TryAcquireAsync(pgLocalConn, pgTx, pgResourceKey);
            var pgHandleResult = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(pgTx, $"{pgResourceKey}:handle", NullLogger.Instance);
            if (pgTryResult.IsSuccess && pgTryResult.Value && pgHandleResult.IsSuccess)
            {
                await using (pgHandleResult.Value)
                {
                    ConsoleUi.PrintSuccess($"PostgresAdvisoryTransactionLock verified (LockId={pgHandleResult.Value.LockId}).");
                }
            }

            await pgTx.CommitAsync();
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }
}
