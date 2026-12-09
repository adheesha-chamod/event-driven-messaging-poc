using Contracts;
using Messaging;

namespace Reporting.Worker;

public class Program
{
    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        builder.AddMessaging(connectionStringName: "Reporting");
        builder.AddEventConsumer<BookingConfirmed, BookingConfirmedHandler>(
            Topology.BookingEventsTopic, Topology.ReportingQueue);

        if (builder.Environment.IsDevelopment())
        {
            builder.Services.Configure<FailureDemoOptions>(builder.Configuration.GetSection("FailureDemo"));
        }

        var host = builder.Build();
        await host.InitializeMessagingAsync();
        await host.RunAsync();
    }
}
