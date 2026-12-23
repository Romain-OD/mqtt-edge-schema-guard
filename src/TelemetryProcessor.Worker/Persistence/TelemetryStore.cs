using System.Diagnostics.Metrics;
using System.Globalization;
using EdgeSchemaGuard.Contracts;
using Microsoft.Data.Sqlite;

namespace TelemetryProcessor.Worker.Persistence;

public sealed class TelemetryStore
{
    public const string MeterName = "EdgeSchemaGuard.Processor";

    private readonly string _connectionString;
    private readonly Counter<long> _persisted;

    public TelemetryStore(IConfiguration configuration, IMeterFactory meterFactory)
    {
        _connectionString = configuration.GetConnectionString("telemetry") ?? DefaultConnectionString();
        _persisted = meterFactory.Create(MeterName)
            .CreateCounter<long>("edge.processor.persisted", unit: "{reading}", description: "Valid readings written to SQLite.");
    }

    public string DataSource => new SqliteConnectionStringBuilder(_connectionString).DataSource;

    public async Task InitializeAsync(CancellationToken ct)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS readings(
                id INTEGER PRIMARY KEY,
                device_id TEXT NOT NULL,
                ts TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                humidity_pct REAL NOT NULL,
                battery_v REAL NOT NULL,
                received_at TEXT NOT NULL);
            """;
        await command.ExecuteNonQueryAsync(ct);
    }

    // ponytail: one INSERT per message (pooled connection) is fine at ~60 msg/s; past ~1k msg/s,
    // batch through a Channel<TelemetryReading> and insert in a single transaction per batch.
    public async Task InsertAsync(TelemetryReading reading, DateTimeOffset receivedAt, CancellationToken ct)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO readings(device_id, ts, temperature_c, humidity_pct, battery_v, received_at)
            VALUES ($device, $ts, $temp, $hum, $bat, $received);
            """;
        command.Parameters.AddWithValue("$device", reading.DeviceId);
        command.Parameters.AddWithValue("$ts", reading.Timestamp.ToString("O", CultureInfo.InvariantCulture));
        command.Parameters.AddWithValue("$temp", reading.TemperatureC);
        command.Parameters.AddWithValue("$hum", reading.HumidityPct);
        command.Parameters.AddWithValue("$bat", reading.BatteryV);
        command.Parameters.AddWithValue("$received", receivedAt.ToString("O", CultureInfo.InvariantCulture));
        await command.ExecuteNonQueryAsync(ct);

        _persisted.Add(1, new KeyValuePair<string, object?>("edge.device_id", reading.DeviceId));
    }

    // bin/ is gitignored, so the default database never lands in the source tree.
    private static string DefaultConnectionString()
    {
        var directory = Path.Combine(AppContext.BaseDirectory, "data");
        Directory.CreateDirectory(directory);
        return new SqliteConnectionStringBuilder { DataSource = Path.Combine(directory, "telemetry.db") }.ToString();
    }
}
