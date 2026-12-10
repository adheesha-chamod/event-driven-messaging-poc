using Booking.Api.Payments;
using Contracts;
using Messaging;

namespace Booking.Api;

public class Program
{
    /// <summary>This service's own queue, for the payment status checks it schedules for itself.</summary>
    public const string PaymentStatusCheckQueue = "booking-payment-status-checks";

    public static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.Services.AddControllers();
        builder.Services.AddOpenApi();
        builder.Services.Configure<PaymentOptions>(builder.Configuration.GetSection(PaymentOptions.SectionName));

        builder.AddMessaging(connectionStringName: "Booking");
        builder.AddEventOutbox(routes => routes
            .Publish<BookingConfirmed>(Topics.BookingEvents)
            .Publish<BookingCancelled>(Topics.BookingEvents)
            .Publish<PaymentStatusCheckDue>(Topics.PaymentEvents));

        // A gateway that cannot tell a payment's status yet is asked again with
        // growing waits of minutes, not seconds (set in configuration).
        builder.AddEventConsumer<PaymentStatusCheckDue, PaymentStatusCheckHandler>(
            Topics.PaymentEvents, PaymentStatusCheckQueue,
            options => builder.Configuration.GetSection("PaymentStatusChecks:Consumer").Bind(options));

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
