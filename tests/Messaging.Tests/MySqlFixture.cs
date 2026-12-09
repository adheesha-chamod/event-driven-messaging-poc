using Messaging;
using Messaging.Tests;
using MySqlConnector;
using Testcontainers.MySql;

[assembly: AssemblyFixture(typeof(MySqlFixture))]

namespace Messaging.Tests;

/// <summary>
/// One MySQL container for the whole test run. Each test class gets its own
/// database, so classes can run in parallel without seeing each other's rows.
/// </summary>
public sealed class MySqlFixture : IAsyncLifetime
{
    private readonly MySqlContainer _container = new MySqlBuilder("mysql:8.4")
        .WithUsername("root")
        .WithPassword("test")
        .Build();

    /// <summary>A server where nothing listens: every connection fails at once.</summary>
    public const string UnreachableConnectionString =
        "Server=127.0.0.1;Port=1;User ID=test;Password=test;Database=test;Connection Timeout=2";

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    /// <summary>Creates an empty database with the given Messaging/Sql scripts applied.</summary>
    public async Task<MySqlDataSource> CreateDatabaseAsync(params string[] scripts)
    {
        var name = $"t_{Guid.NewGuid():N}";
        await using (var server = new MySqlConnection(_container.GetConnectionString()))
        {
            await server.OpenAsync();
            await using var create = new MySqlCommand($"CREATE DATABASE {name}", server);
            await create.ExecuteNonQueryAsync();
        }

        var connectionString = new MySqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name };
        var dataSource = new MySqlDataSource(connectionString.ConnectionString);
        foreach (var script in scripts)
        {
            await using var connection = await dataSource.OpenConnectionAsync();
            await using var command = new MySqlCommand(SchemaScript.Read(script), connection);
            await command.ExecuteNonQueryAsync();
        }

        return dataSource;
    }
}

internal static class Db
{
    public static async Task<T?> ScalarAsync<T>(this MySqlDataSource dataSource, string sql, params (string Name, object Value)[] parameters)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await using var command = new MySqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        var result = await command.ExecuteScalarAsync();
        return result is null or DBNull ? default : (T)Convert.ChangeType(result, Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T));
    }

    public static async Task ExecuteAsync(this MySqlDataSource dataSource, string sql, params (string Name, object Value)[] parameters)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
        await using var command = new MySqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        await command.ExecuteNonQueryAsync();
    }

    /// <summary>Polls until <paramref name="condition"/> holds, or fails after <paramref name="timeout"/>.</summary>
    public static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout, string because)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                Assert.Fail($"Timed out after {timeout.TotalSeconds:0} s waiting until {because}.");
            }

            await Task.Delay(50);
        }
    }
}
