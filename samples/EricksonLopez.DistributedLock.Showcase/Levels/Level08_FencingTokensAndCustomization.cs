// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level08_FencingTokensAndCustomization : ILevel
{
    public int LevelNumber => 8;

    public string Title => "Custom Extensibility & Fencing Tokens";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 8 — Custom Extensibility & Fencing Tokens",
            "DI seam replacement of IDistributedLockProvider and Kleppmann fencing token protection.");

        // 1. Register custom IDistributedLockProvider seam in DI container
        var services = new ServiceCollection();
        services.AddSingleton<IDistributedLockProvider, InMemoryDistributedLockProvider>();
        await using var sp = services.BuildServiceProvider();

        var provider = sp.GetRequiredService<IDistributedLockProvider>();
        var storage = new SimulatedStorage();
        const string resourceId = "orders:order-456:state";

        // Client 1 acquires lock with Fencing Token N
        var client1Acquire = await provider.TryAcquireHandleAsync(resourceId);
        if (client1Acquire.IsSuccess)
        {
            var handle1 = client1Acquire.Value;
            var token1 = handle1.FencingToken ?? 1L;
            ConsoleUi.PrintSuccess($"Client 1 acquired lock with Fencing Token: {token1}");

            await handle1.DisposeAsync();

            // Client 2 acquires lock with Fencing Token N + 1
            var client2Acquire = await provider.TryAcquireHandleAsync(resourceId);
            if (client2Acquire.IsSuccess)
            {
                var handle2 = client2Acquire.Value;
                var token2 = handle2.FencingToken ?? 2L;
                ConsoleUi.PrintSuccess($"Client 2 acquired lock with Fencing Token: {token2}");

                var write2Success = storage.TryWriteWithFencing(resourceId, token2, () =>
                    ConsoleUi.PrintSuccess("Client 2: Write persisted successfully."));
                if (!write2Success)
                {
                    throw new InvalidOperationException("Client 2 write with newer fencing token should succeed.");
                }

                await handle2.DisposeAsync();
            }

            // Client 1 awakens after STW GC pause and attempts stale write with token1
            var write1Success = storage.TryWriteWithFencing(resourceId, token1, () =>
                throw new InvalidOperationException("Split-brain stale write should have been rejected."));

            if (!write1Success)
            {
                ConsoleUi.PrintSuccess($"PROTECTION CONFIRMED: Storage rejected stale token ({token1}).");
            }
        }
    }
}
