using Booking.Api.Data;
using Booking.Api.Payments;
using Contracts;
using Messaging;
using Microsoft.EntityFrameworkCore;
using Wolverine.EntityFrameworkCore;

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

        // A gateway that cannot tell a payment's status yet is asked again with
        // growing waits of minutes, not seconds (set in configuration).
        builder.AddMessaging(connectionStringName: "Booking", messaging => messaging
            .Publish<BookingConfirmed>(Topics.BookingEvents)
            .Publish<BookingCancelled>(Topics.BookingEvents)
            .Publish<PaymentStatusCheckDue>(Topics.PaymentEvents)
            .Consume(PaymentStatusCheckQueue,
                events => events.Receive<PaymentStatusCheckDue>(Topics.PaymentEvents),
                options => builder.Configuration.GetSection("PaymentStatusChecks:Consumer").Bind(options))
            .Wolverine(options => options.UseEntityFrameworkCoreTransactions()));

        // The service's own database; Wolverine's EF Core outbox saves events
        // in the same transaction as the service's changes.
        var connectionString = builder.Configuration.GetConnectionString("Booking")!;
        builder.Services.AddDbContextWithWolverineIntegration<BookingDbContext>(
            options => options.UseNpgsql(connectionString), Topology.WolverineSchema);
        builder.Services.AddScoped<IdempotentEvents>();
        builder.Services.AddHostedService<IdempotencyKeyCleanup>();
        builder.Services.AddSingleton(TimeProvider.System);

        var app = builder.Build();

        if (app.Environment.IsDevelopment())
        {
            app.MapOpenApi();

            // In Development the app creates its own tables; elsewhere the
            // deployment's migration step does.
            await using var scope = app.Services.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<BookingDbContext>().Database
                .ExecuteSqlRawAsync(BookingDbContext.CreateTablesSql);
        }

        app.MapControllers();

        await app.InitializeMessagingAsync();
        await app.RunAsync();
    }
}
