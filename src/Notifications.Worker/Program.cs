using Contracts;
using Messaging;

namespace Notifications.Worker;

public class Program
{
    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        builder.AddMessaging(connectionStringName: "Notifications");
        builder.AddEventConsumer<BookingConfirmed, BookingConfirmedHandler>(
            Topology.BookingEventsTopic, Topology.NotificationsQueue);

        var host = builder.Build();
        await host.InitializeMessagingAsync();
        await host.RunAsync();
    }
}
