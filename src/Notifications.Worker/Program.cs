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
        builder.AddMessaging(connectionStringName: "Notifications");
        builder.AddEventConsumer(Queue, handlers => handlers
            .Handle<BookingConfirmed, BookingConfirmedHandler>(Topics.BookingEvents)
            .Handle<BookingCancelled, BookingCancelledHandler>(Topics.BookingEvents));

        var host = builder.Build();
        await host.InitializeMessagingAsync();
        await host.RunAsync();
    }
}
