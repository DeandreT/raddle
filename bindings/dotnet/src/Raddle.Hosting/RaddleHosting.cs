using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Raddle.Hosting;

public interface IDeliveryHandler<in T>
{
    ValueTask HandleAsync(T message, CancellationToken cancellation);
}

public sealed class DeliveryRoutes
{
    private readonly IServiceScopeFactory scopes;
    internal RaddleBuilder Builder { get; } = new();

    internal DeliveryRoutes(IServiceScopeFactory scopes) => this.scopes = scopes;

    public DeliveryRoutes Handle<T, THandler>(
        WireContract<T> contract,
        string endpoint = "managed"
    )
        where THandler : class, IDeliveryHandler<T>
    {
        Builder.Handle(
            contract,
            async (message, cancellation) =>
            {
                await using var scope = scopes.CreateAsyncScope();
                var handler = scope.ServiceProvider.GetRequiredService<THandler>();
                await handler.HandleAsync(message, cancellation).ConfigureAwait(false);
            },
            endpoint
        );
        return this;
    }
}

public static class RaddleHosting
{
    public static IServiceCollection AddRaddle(
        this IServiceCollection services,
        Action<DeliveryRoutes> configure,
        Raddle.HostOptions? options = null
    )
    {
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(service => service.ServiceType == typeof(RaddleBus)))
            throw new InvalidOperationException("Configure Raddle once per host.");

        services.AddSingleton(provider =>
        {
            var routes = new DeliveryRoutes(provider.GetRequiredService<IServiceScopeFactory>());
            configure(routes);
            return new RaddleBus(routes.Builder, options);
        });
        return services.AddHostedService<RuntimeService>();
    }

    private sealed class RuntimeService(RaddleBus bus, IHostApplicationLifetime lifetime)
        : IHostedService, IAsyncDisposable, IDisposable
    {
        private readonly CancellationTokenRegistration withdrawal =
            lifetime.ApplicationStopping.Register(bus.Withdraw);

        public Task StartAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bus.Start();
            return Task.CompletedTask;
        }

        // An expired host budget must not detach handlers from their DI container.
        public Task StopAsync(CancellationToken cancellationToken) => bus.StopAsync();

        public async ValueTask DisposeAsync()
        {
            await withdrawal.DisposeAsync().ConfigureAwait(false);
            await bus.StopAsync().ConfigureAwait(false);
        }

        public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();
    }
}
