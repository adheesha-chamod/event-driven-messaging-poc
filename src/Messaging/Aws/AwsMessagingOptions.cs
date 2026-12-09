namespace Messaging.Aws;

/// <summary>
/// AWS settings, bound from the "Aws" configuration section. On real AWS only
/// <see cref="Region"/> is set: credentials come from the SDK's default chain
/// (for example the task role) and Terraform owns the topics and queues.
/// </summary>
public sealed class AwsMessagingOptions
{
    public const string SectionName = "Aws";

    public string Region { get; set; } = "us-east-1";

    /// <summary>Endpoint of a local emulator; null on real AWS.</summary>
    public string? ServiceUrl { get; set; }

    /// <summary>
    /// Folder where the AWS Emulator writes this run's credentials and CA
    /// certificate (for example ../.aws-emulator/9297), relative to the content root.
    /// Null on real AWS.
    /// </summary>
    public string? EmulatorDirectory { get; set; }

    /// <summary>Create missing topics, queues and subscriptions at startup.</summary>
    public bool AutoProvision { get; set; }
}
