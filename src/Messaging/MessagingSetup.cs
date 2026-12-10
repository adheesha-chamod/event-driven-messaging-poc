using System.Reflection;
using JasperFx;
using Messaging.Aws;
using Messaging.CloudEvents;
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
    /// duplicates) and scheduled events; events go to SNS topics and come in
    /// from this service's own SQS queue as CloudEvents; failed events are
    /// retried with growing waits, then moved to the queue's dead-letter queue.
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
        var serializer = new CloudEventSerializer(eventTypes, builder.Environment.ApplicationName);
        var mapper = new CloudEventEnvelopeMapper();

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
            opts.AddSerializer(serializer);
            foreach (var (type, name) in eventTypes.All)
            {
                opts.RegisterMessageType(type, name);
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

                foreach (var (type, topic) in messaging.Published)
                {
                    opts.PublishMessage(type).ToSnsTopic(topic).InteropWith(mapper).DefaultSerializer(serializer);
                }
            }

            if (messaging.Consumer is { } consumer)
            {
                var deadLetterQueue = Topology.DeadLetterQueueFor(consumer.Queue);
                var sqs = opts.UseAmazonSqsTransport(config => clients.Configure(config))
                    .DefaultDeadLetterQueueName(deadLetterQueue);
                if (clients.Credentials is { } credentials)
                {
                    sqs.Credentials(credentials);
                }

                // Read the dead-letter time, so a replayed dead letter is recognised.
                opts.ListenToSqsQueue(consumer.Queue, queue => queue.MessageAttributeNames = [CloudEventEnvelopeMapper.FailedAt])
                    .InteropWith(mapper)
                    .DefaultSerializer(serializer)
                    // Dead letters keep the original CloudEvent as their body (by
                    // default Wolverine writes its own binary envelope there), so
                    // any tool can read them and a move task can replay them.
                    .ConfigureDeadLetterQueue(deadLetterQueue, queue => queue.Mapper = mapper);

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
