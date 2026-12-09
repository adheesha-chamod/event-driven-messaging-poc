using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Amazon.Runtime;
using Amazon.Runtime.CredentialManagement;

namespace Messaging.Aws;

/// <summary>
/// Reads what the AWS Emulator writes for each run: SigV4 keys and the CA
/// certificate it signs its HTTPS certificate with. Both change when the
/// emulator restarts, so the apps must be restarted with it.
/// </summary>
internal sealed class AwsEmulator
{
    private readonly X509Certificate2 _caCertificate;

    private AwsEmulator(AWSCredentials credentials, X509Certificate2 caCertificate)
    {
        Credentials = credentials;
        _caCertificate = caCertificate;
    }

    public AWSCredentials Credentials { get; }

    public static AwsEmulator Load(string directory, string basePath)
    {
        var fullPath = Path.GetFullPath(directory, basePath);
        var credentialsFile = Path.Combine(fullPath, "emulator_credentials");
        var caFile = Path.Combine(fullPath, "ca.pem");

        if (!File.Exists(credentialsFile) || !File.Exists(caFile))
        {
            throw new InvalidOperationException(
                $"AWS Emulator files not found in '{fullPath}'. Start it with 'docker compose up -d'.");
        }

        var store = new SharedCredentialsFile(credentialsFile);
        var profileName = store.ListProfileNames().FirstOrDefault()
            ?? throw new InvalidOperationException($"No profile in '{credentialsFile}'.");

        if (!new CredentialProfileStoreChain(credentialsFile).TryGetAWSCredentials(profileName, out var credentials))
        {
            throw new InvalidOperationException($"Profile '{profileName}' in '{credentialsFile}' has no usable keys.");
        }

        return new AwsEmulator(credentials, X509Certificate2.CreateFromPem(File.ReadAllText(caFile)));
    }

    public void Apply(ClientConfig config)
    {
        config.HttpClientFactory = new TrustingHttpClientFactory(_caCertificate);
        config.DisableHostPrefixInjection = true;
    }

    /// <summary>
    /// Validates the emulator's certificate against its own CA instead of the
    /// machine's trust store. Every other TLS check stays on.
    /// </summary>
    private sealed class TrustingHttpClientFactory(X509Certificate2 caCertificate) : HttpClientFactory
    {
        public override HttpClient CreateHttpClient(IClientConfig clientConfig)
        {
            var handler = new HttpClientHandler
            {
                ServerCertificateCustomValidationCallback = (_, certificate, _, errors) =>
                {
                    if (errors == SslPolicyErrors.None)
                    {
                        return true;
                    }

                    if (certificate is null || (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
                    {
                        return false;
                    }

                    using var chain = new X509Chain();
                    chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                    chain.ChainPolicy.CustomTrustStore.Add(caCertificate);
                    chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                    return chain.Build(certificate);
                }
            };

            return new HttpClient(handler) { Timeout = clientConfig.Timeout ?? TimeSpan.FromSeconds(100) };
        }
    }
}
