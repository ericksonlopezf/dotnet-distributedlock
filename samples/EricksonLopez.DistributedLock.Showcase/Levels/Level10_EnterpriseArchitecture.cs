// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using ResultT = EricksonLopez.Result.Result<string>;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level10_EnterpriseArchitecture : ILevel
{
    public int LevelNumber => 10;

    public string Title => "Enterprise Reference Architecture (Zero-Reflection AOT Pipeline)";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 10 — Enterprise Reference Architecture",
            "AOT-safe static lock metadata binding alongside [DistributedLock] attribute contracts.");

        var lockProvider = new InMemoryDistributedLockProvider();
        var dispatcher = new EnterpriseCommandDispatcher(lockProvider);

        var command = new ProcessPayoutCommand("payout-9871", 2500.00m);

        // Demonstrate reading DistributedLockAttribute properties directly (compile-time metadata contract)
        var attr = new DistributedLockAttribute("payouts:{PayoutId}")
        {
            TimeoutSeconds = 3,
            Blocking = true
        };
        ConsoleUi.PrintInfo($"Attribute Contract: Pattern='{attr.ResourceKeyPattern}', TimeoutSeconds={attr.TimeoutSeconds}, Blocking={attr.Blocking}");

        var result = await dispatcher.DispatchAsync(command, async (cmd, ct) =>
        {
            await Task.Delay(25, ct);
            return $"Payout {cmd.PayoutId} of ${cmd.Amount} executed successfully.";
        });

        if (result.IsSuccess)
        {
            ConsoleUi.PrintSuccess($"Pipeline result: {result.Value}");
        }
        else
        {
            throw new InvalidOperationException($"Pipeline failure: {result.Error.Description}");
        }
    }

    /// <summary>
    /// AOT-safe contract enabling static key resolution without runtime reflection.
    /// </summary>
    public interface ILockableCommand
    {
        string ResolveLockKey();
        int TimeoutSeconds { get; }
        bool Blocking { get; }
    }

    [DistributedLock("payouts:{PayoutId}", TimeoutSeconds = 3, Blocking = true)]
    public sealed record ProcessPayoutCommand(string PayoutId, decimal Amount) : ILockableCommand
    {
        public string ResolveLockKey() => $"payouts:{PayoutId}";
        public int TimeoutSeconds => 3;
        public bool Blocking => true;
    }

    public sealed class EnterpriseCommandDispatcher(IDistributedLockProvider provider)
    {
        public async Task<ResultT> DispatchAsync<TCommand>(
            TCommand command,
            Func<TCommand, CancellationToken, Task<string>> handler,
            CancellationToken cancellationToken = default)
            where TCommand : ILockableCommand
        {
            var resourceKey = command.ResolveLockKey();
            EricksonLopez.Result.Result<IDistributedLockHandle> acquireResult;

            if (!command.Blocking)
            {
                acquireResult = await provider.TryAcquireHandleAsync(resourceKey, cancellationToken).ConfigureAwait(false);
            }
            else if (command.TimeoutSeconds == 0)
            {
                acquireResult = await provider.AcquireHandleAsync(resourceKey, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                acquireResult = await provider.TryAcquireHandleAsync(
                    resourceKey,
                    TimeSpan.FromSeconds(command.TimeoutSeconds),
                    cancellationToken).ConfigureAwait(false);
            }

            if (acquireResult.IsFailure)
            {
                return acquireResult.Error;
            }

            await using var handle = acquireResult.Value;
            try
            {
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, handle.HandleLostToken);
                var value = await handler(command, linkedCts.Token).ConfigureAwait(false);
                return ResultT.Success(value);
            }
            catch (OperationCanceledException) when (handle.HandleLostToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                return DistributedLockErrors.LockLost;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return DistributedLockErrors.Canceled;
            }
        }
    }
}
