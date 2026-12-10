using System.Reflection;
using JasperFx;
using Messaging.Aws;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.AmazonSns;
using Wolverine.AmazonSqs;
using Wolverine.ErrorHandling;
using Wolverine.Postgresql;

namespace Messaging;

public static class MessagingSetup
{
    /// <summary>
    /// Sets up Wolverine for this service: its PostgreSQL database holds the
    /// outbox (events wait there until SNS has them), the inbox (drops
    /// duplicates), scheduled events and dead letters; each event type goes to
    /// its own SNS topic and comes in from this service's own SQS queue, in
    /// Wolverine's own message format; failed events are retried with growing
    /// waits, then moved to the queue's dead-letter queue, from where Wolverine
    /// copies them into its dead-letter table for inspection and replay.
    /// Uses real AWS, or the local AWS Emulator when "Aws:ServiceUrl" is set.
    /// </summary>
    public static IHostApplicationBuilder AddMessaging(
        this IHostApplicationBuilder builder, string connectionStringName, Action<MessagingBuilder> configure)
    {
        var messaging = new MessagingBuilder();
        configure(messaging);

        var aws = builder.Configuration.GetSection(AwsMessagingOptions.SectionName).Get<AwsMessagingOptions>()
                  ?? new AwsMessagingOptions();
        var connectionString = builder.Configuration.GetConnectionString(connectionStringName)
                               ?? throw new InvalidOperationException($"Connection string '{connectionStringName}' is missing.");
        var clients = new AwsClients(aws, builder.Environment.ContentRootPath);

        builder.Services.AddSingleton(aws);
        builder.Services.AddSingleton(messaging);
        if (aws.AutoProvision)
        {
            builder.Services.AddSingleton(clients.CreateSns());
            builder.Services.AddSingleton(clients.CreateSqs());
            builder.Services.AddSingleton<LocalAwsProvisioner>();
        }

        var eventTypes = messaging.EventTypes;

        builder.UseWolverine(opts =>
        {
            opts.ServiceName = builder.Environment.ApplicationName;
            // The library calls UseWolverine, so name the service's own assembly
            // for Wolverine to find its handlers in.
            opts.ApplicationAssembly = Assembly.Load(new AssemblyName(builder.Environment.ApplicationName));

            // Wolverine creates its tables at startup, except in Production, where
            // the deployment's migration step does ("resources setup").
            opts.PersistMessagesWithPostgresql(connectionString, Topology.WolverineSchema);
            opts.AutoBuildMessageStorageOnStartup =
                builder.Environment.IsProduction() ? AutoCreate.None : AutoCreate.CreateOrUpdate;
            opts.Policies.UseDurableOutboxOnAllSendingEndpoints();
            opts.Policies.UseDurableInboxOnAllListeners();
            opts.Durability.KeepAfterMessageHandling = Topology.ProcessedEventRetention;

            // Event IDs are UUIDv7, so they sort by time.
            opts.EnvelopeIdGeneration = EnvelopeIdGeneration.GuidV7;
            // Event data is System.Text.Json with the EventJson rules; each event
            // is known on the wire by its [MessageIdentity] name, not its .NET name.
            opts.UseSystemTextJsonForSerialization(json => EventJson.Apply(json));
            foreach (var type in eventTypes.Keys)
            {
                opts.RegisterMessageType(type);
            }

            if (messaging.Published.Count > 0)
            {
                var sns = opts.UseAmazonSnsTransport(config => clients.Configure(config));
                if (clients.Credentials is { } credentials)
                {
                    sns.Credentials(credentials);
                }

                // Without it Wolverine finds a topic's ARN by listing topics, which
                // the AWS Emulator cannot page through; creating a topic that exists
                // returns its ARN. On real AWS, Terraform owns the topics.
                if (aws.AutoProvision)
                {
                    sns.AutoProvision();
                }

                foreach (var type in messaging.Published)
                {
                    opts.PublishMessage(type).ToSnsTopic(EventNames.TopicOf(type));
                }
            }

            if (messaging.Consumer is { } consumer)
            {
                var deadLetterQueue = Topology.DeadLetterQueueFor(consumer.Queue);
                // Wolverine moves a failed event to the queue's SQS dead-letter queue
                // (by default one shared "wolverine-dead-letter-queue"), then drains
                // that queue into its wolverine_dead_letters table, where it can be
                // queried and replayed. SNS delivery failures and SQS's own redrive
                // land in the same dead-letter queue, so they are drained too.
                var sqs = opts.UseAmazonSqsTransport(config => clients.Configure(config))
                    .DefaultDeadLetterQueueName(deadLetterQueue)
                    .EnableDeadLetterQueueRecovery();
                if (clients.Credentials is { } credentials)
                {
                    sqs.Credentials(credentials);
                }

                opts.ListenToSqsQueue(consumer.Queue);

                // A service has one queue, so its retry settings apply to all its handlers.
                opts.DefaultExecutionTimeout = consumer.Options.HandlerTimeout;
                opts.UnknownMessageBehavior = UnknownMessageBehavior.DeadLetterQueue;
                var retryDelays = consumer.Options.RetryDelays;
                if (retryDelays.Length > 0)
                {
                    opts.OnException<Exception>().ScheduleRetry(retryDelays).Then.MoveToErrorQueue();
                }
                else
                {
                    opts.OnException<Exception>().MoveToErrorQueue();
                }
            }

            messaging.ConfigureWolverine?.Invoke(opts);
        });

        return builder;
    }

    /// <summary>
    /// With "Aws:AutoProvision" (local only), creates this service's topics,
    /// queues and subscriptions the way Terraform does on real AWS. Run before
    /// the host starts.
    /// </summary>
    public static async Task InitializeMessagingAsync(this IHost host, CancellationToken ct = default)
    {
        if (host.Services.GetService<LocalAwsProvisioner>() is { } provisioner)
        {
            await provisioner.ProvisionAsync(ct);
        }
    }
}
