using Amazon;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SQS;

namespace Messaging.Aws;

/// <summary>
/// Builds SNS and SQS clients for real AWS, or for the local AWS Emulator when
/// "Aws:ServiceUrl" is set.
/// </summary>
internal sealed class AwsClients
{
    private readonly AwsMessagingOptions _options;
    private readonly AwsEmulator? _emulator;

    public AwsClients(AwsMessagingOptions options, string contentRootPath)
    {
        _options = options;
        _emulator = options.EmulatorDirectory is null ? null : AwsEmulator.Load(options.EmulatorDirectory, contentRootPath);
    }

    /// <summary>Null on real AWS: the SDK's default credential chain applies.</summary>
    public AWSCredentials? Credentials => _emulator?.Credentials;

    public void Configure(ClientConfig config)
    {
        config.RegionEndpoint = RegionEndpoint.GetBySystemName(_options.Region);
        if (_options.ServiceUrl is not null)
        {
            config.ServiceURL = _options.ServiceUrl;
            config.AuthenticationRegion = _options.Region;
        }

        _emulator?.Apply(config);
    }

    public IAmazonSQS CreateSqs()
    {
        var config = new AmazonSQSConfig();
        Configure(config);
        return Credentials is null ? new AmazonSQSClient(config) : new AmazonSQSClient(Credentials, config);
    }

    public IAmazonSimpleNotificationService CreateSns()
    {
        var config = new AmazonSimpleNotificationServiceConfig();
        Configure(config);
        return Credentials is null
            ? new AmazonSimpleNotificationServiceClient(config)
            : new AmazonSimpleNotificationServiceClient(Credentials, config);
    }
}
