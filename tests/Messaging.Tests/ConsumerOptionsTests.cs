using Messaging.Consumers;

namespace Messaging.Tests;

public sealed class ConsumerOptionsTests
{
    [Fact]
    public void Default_retries_wait_4_8_16_and_32_seconds()
    {
        Assert.Equal([4, 8, 16, 32], new ConsumerOptions().RetryDelays.Select(d => (int)d.TotalSeconds));
    }

    [Fact]
    public void Slow_retries_wait_minutes()
    {
        // The payment status check's production setting: 1, 2, 4, 8, 16 minutes.
        var options = new ConsumerOptions { FirstRetryDelay = TimeSpan.FromMinutes(1), MaxAttempts = 6 };

        Assert.Equal([1, 2, 4, 8, 16], options.RetryDelays.Select(d => (int)d.TotalMinutes));
        options.Validate("payment-checks");
    }

    [Fact]
    public void One_attempt_means_no_retries()
    {
        Assert.Empty(new ConsumerOptions { MaxAttempts = 1 }.RetryDelays);
    }

    public static TheoryData<Action<ConsumerOptions>> InvalidOptions => new()
    {
        o => o.MaxAttempts = 0,
        o => o.MaxAttempts = 21,
        o => o.FirstRetryDelay = TimeSpan.FromSeconds(-1),
        o => o.HandlerTimeout = TimeSpan.Zero
    };

    [Theory]
    [MemberData(nameof(InvalidOptions))]
    public void Invalid_settings_are_rejected_at_startup(Action<ConsumerOptions> change)
    {
        var options = new ConsumerOptions();
        change(options);

        var error = Assert.Throws<InvalidOperationException>(() => options.Validate("my-queue"));
        Assert.Contains("my-queue", error.Message);
    }
}
