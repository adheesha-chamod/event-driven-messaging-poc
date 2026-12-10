using Contracts;
using Messaging;

namespace Reporting.Worker;

public class Program
{
    /// <summary>This service's own queue: one for every event type it handles.</summary>
    public const string Queue = "reporting-booking-events";

    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        builder.AddMessaging(connectionStringName: "Reporting");
        builder.AddEventConsumer(Queue, handlers => handlers
            .Handle<BookingConfirmed, BookingConfirmedHandler>(Topics.BookingEvents)
            .Handle<BookingCancelled, BookingCancelledHandler>(Topics.BookingEvents));

        if (builder.Environment.IsDevelopment())
        {
            builder.Services.Configure<FailureDemoOptions>(builder.Configuration.GetSection("FailureDemo"));
        }

        var host = builder.Build();
        await host.InitializeMessagingAsync();
        await host.RunAsync();
    }
}
