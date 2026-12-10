using System.Reflection;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Messaging.Aws;
using Messaging.CloudEvents;
using Messaging.Consumers;
using Messaging.Outbox;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Messaging;

public static class MessagingSetup
{
    /// <summary>
    /// Registers SNS and SQS clients for real AWS, or for the local AWS Emulator
    /// when "Aws:ServiceUrl" is set, and the service's own PostgreSQL database.
    /// </summary>
    public static IHostApplicationBuilder AddMessaging(this IHostApplicationBuilder builder, string connectionStringName)
    {
        var options = builder.Configuration.GetSection(AwsMessagingOptions.SectionName).Get<AwsMessagingOptions>()
            ?? new AwsMessagingOptions();
        var connectionString = builder.Configuration.GetConnectionString(connectionStringName)
            ?? throw new InvalidOperationException($"Connection string '{connectionStringName}' is missing.");
        var clients = new AwsClients(options, builder.Environment.ContentRootPath);

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(clients.CreateSns());
        builder.Services.AddSingleton(clients.CreateSqs());
        builder.Services.AddNpgsqlDataSource(connectionString);
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.AddSingleton<LocalAwsProvisioner>();
        return builder;
    }

    /// <summary>
    /// Adds the outbox: <see cref="EventOutbox"/> to raise events and the relay
    /// that publishes them to the topics set in <paramref name="routes"/>.
    /// </summary>
    public static IHostApplicationBuilder AddEventOutbox(this IHostApplicationBuilder builder, Action<EventRoutes> routes)
    {
        var eventRoutes = new EventRoutes();
        routes(eventRoutes);

        builder.Services.AddSingleton(eventRoutes);
        builder.Services.AddSingleton<OutboxSignal>();
        builder.Services.AddSingleton<TopicArns>();
        builder.Services.AddSingleton<EventOutbox>();
        builder.Services.AddHostedService<OutboxRelay>();
        builder.Services.AddSingleton(new SchemaScript("outbox_events.sql"));
        return builder;
    }

    /// <summary>
    /// Consumes <typeparamref name="TEvent"/> from this service's own queue,
    /// subscribed to <paramref name="topic"/> for that event type only. A
    /// service that handles several event types uses the other overload, with
    /// one queue for all of them.
    /// </summary>
    public static IHostApplicationBuilder AddEventConsumer<TEvent, THandler>(
        this IHostApplicationBuilder builder, string topic, string queue, Action<ConsumerOptions>? configure = null)
        where THandler : class, IEventHandler<TEvent> =>
        builder.AddEventConsumer(queue, handlers => handlers.Handle<TEvent, THandler>(topic), configure);

    /// <summary>
    /// Consumes this service's own <paramref name="queue"/>: one queue (and one
    /// dead-letter queue) for every event type in <paramref name="handlers"/>,
    /// subscribed to each topic for those types only.
    /// </summary>
    public static IHostApplicationBuilder AddEventConsumer(
        this IHostApplicationBuilder builder,
        string queue,
        Action<EventConsumerBuilder> handlers,
        Action<ConsumerOptions>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        var consumer = new EventConsumerBuilder();
        handlers(consumer);
        if (consumer.Routes.Count == 0)
        {
            throw new InvalidOperationException($"Queue '{queue}' has no event handlers.");
        }

        var options = new ConsumerOptions();
        configure?.Invoke(options);
        options.Validate(queue);

        if (builder.Services.Any(d => d.ImplementationInstance is EventSubscription existing && existing.Queue == queue))
        {
            throw new InvalidOperationException(
                $"Queue '{queue}' is already consumed; add all its event types in one AddEventConsumer call.");
        }

        var routes = consumer.Routes;
        foreach (var handlerType in routes.Values.Select(r => r.HandlerType).Distinct())
        {
            builder.Services.TryAddScoped(handlerType);
        }

        builder.Services.TryAddSingleton<ProcessedEvents>();
        builder.Services.TryAddSingleton<EntityVersions>();
        builder.Services.AddSingleton(new EventSubscription(queue, options, routes.Values
            .GroupBy(r => r.Topic)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<string>)g.Select(r => r.EventType).ToArray())));
        builder.Services.AddSingleton(new SchemaScript("processed_events.sql"));
        builder.Services.AddSingleton(new SchemaScript("entity_versions.sql"));
        builder.Services.AddSingleton<IHostedService>(sp =>
            ActivatorUtilities.CreateInstance<EventConsumer>(sp, queue, routes, options));
        return builder;
    }

    /// <summary>
    /// In Development, creates this service's tables; with "Aws:AutoProvision",
    /// creates its topics, queues and subscriptions. Run before the host starts.
    /// On real AWS the same SQL scripts run in the deployment's migration step and
    /// Terraform creates the AWS resources.
    /// </summary>
    public static async Task InitializeMessagingAsync(this IHost host, CancellationToken ct = default)
    {
        var services = host.Services;
        var logger = services.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(MessagingSetup));

        if (services.GetRequiredService<IHostEnvironment>().IsDevelopment())
        {
            var dataSource = services.GetRequiredService<NpgsqlDataSource>();
            foreach (var script in services.GetServices<SchemaScript>().Select(s => s.Name).Distinct())
            {
                await using var connection = await dataSource.OpenConnectionAsync(ct);
                await using var command = new NpgsqlCommand(SchemaScript.Read(script), connection);
                await command.ExecuteNonQueryAsync(ct);
                logger.LogInformation("Applied {Script}", script);
            }
        }

        if (services.GetRequiredService<AwsMessagingOptions>().AutoProvision)
        {
            var topics = services.GetService<EventRoutes>()?.Topics ?? [];
            await services.GetRequiredService<LocalAwsProvisioner>().ProvisionAsync(topics, ct);
        }
    }
}

/// <summary>
/// The tables the library needs, for a service's own migrations (for example
/// an EF Core migration's <c>migrationBuilder.Sql(MessagingSchema.Outbox)</c>).
/// Each script is safe to run again.
/// </summary>
public static class MessagingSchema
{
    /// <summary>The outbox table, for services that raise events.</summary>
    public static string Outbox => SchemaScript.Read("outbox_events.sql");

    /// <summary>The handled-event table, for services that consume events.</summary>
    public static string ProcessedEvents => SchemaScript.Read("processed_events.sql");

    /// <summary>The newest handled version per entity, for consumers (see <see cref="Consumers.EntityVersions"/>).</summary>
    public static string EntityVersions => SchemaScript.Read("entity_versions.sql");
}

/// <summary>A SQL script (in Messaging/Sql) that creates tables this service needs.</summary>
internal sealed record SchemaScript(string Name)
{
    public static string Read(string name)
    {
        using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream($"Messaging.Sql.{name}")
            ?? throw new InvalidOperationException($"SQL script {name} is not embedded.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
