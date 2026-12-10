using Contracts;
using Messaging;

namespace Notifications.Worker;

public class Program
{
    /// <summary>This service's own queue: one for every event type it handles.</summary>
    public const string Queue = "notifications-booking-events";

    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        builder.AddMessaging(connectionStringName: "Notifications", messaging => messaging
            .Consume(Queue, events => events
                .Receive<BookingConfirmed>(Topics.BookingEvents)
                .Receive<BookingCancelled>(Topics.BookingEvents)));

        var host = builder.Build();
        await host.InitializeMessagingAsync();
        await host.RunAsync();
    }
}
