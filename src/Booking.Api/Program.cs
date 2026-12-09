using Contracts;
using Messaging;

namespace Booking.Api;

public class Program
{
    public static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.Services.AddControllers();
        builder.Services.AddOpenApi();
        builder.AddMessaging(connectionStringName: "Booking");
        builder.AddEventOutbox(routes => routes.Publish<BookingConfirmed>(Topology.BookingEventsTopic));

        var app = builder.Build();

        if (app.Environment.IsDevelopment())
        {
            app.MapOpenApi();
        }

        app.MapControllers();

        await app.InitializeMessagingAsync();
        await app.RunAsync();
    }
}
