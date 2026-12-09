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
using MySqlConnector;

namespace Messaging;

public static class MessagingSetup
{
    /// <summary>
    /// Registers SNS and SQS clients for real AWS, or for the local AWS Emulator
    /// when "Aws:ServiceUrl" is set, and the service's own MySQL database.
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
        builder.Services.AddMySqlDataSource(connectionString);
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
    /// subscribed to <paramref name="topic"/> for that event type only.
    /// </summary>
    public static IHostApplicationBuilder AddEventConsumer<TEvent, THandler>(
        this IHostApplicationBuilder builder, string topic, string queue)
        where THandler : class, IEventHandler<TEvent>
    {
        builder.Services.AddScoped<THandler>();
        builder.Services.TryAddSingleton<ProcessedEvents>();
        builder.Services.AddSingleton(new EventSubscription(topic, queue, [CloudEvent.TypeOf(typeof(TEvent))]));
        builder.Services.AddSingleton(new SchemaScript("processed_events.sql"));
        builder.Services.AddSingleton<IHostedService>(sp =>
            ActivatorUtilities.CreateInstance<EventConsumer<TEvent, THandler>>(sp, queue));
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
            var dataSource = services.GetRequiredService<MySqlDataSource>();
            foreach (var script in services.GetServices<SchemaScript>().Select(s => s.Name).Distinct())
            {
                await using var connection = await dataSource.OpenConnectionAsync(ct);
                await using var command = new MySqlCommand(SchemaScript.Read(script), connection);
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
