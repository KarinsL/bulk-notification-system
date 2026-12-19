using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace Notification.Infrastructure.Messaging;

public class RabbitMqOptions
{
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
}

/// <summary>
/// Giữ một kết nối TCP dài hạn tới RabbitMQ cho cả tiến trình (singleton);
/// mỗi nơi sử dụng tự tạo channel riêng từ kết nối này.
/// </summary>
public sealed class RabbitMqConnection(IOptions<RabbitMqOptions> options, ILogger<RabbitMqConnection> log) : IAsyncDisposable
{
    readonly SemaphoreSlim _lock = new(1, 1);
    IConnection? _connection;

    public bool IsConnected => _connection?.IsOpen == true;

    public async Task<IConnection> GetAsync(CancellationToken ct = default)
    {
        // Đã tạo thì dùng lại: khi mất kết nối, AutomaticRecovery của client tự khôi phục.
        if (_connection is not null) return _connection;

        await _lock.WaitAsync(ct);
        try
        {
            if (_connection is not null) return _connection;

            var o = options.Value;
            var factory = new ConnectionFactory
            {
                HostName = o.HostName,
                Port = o.Port,
                UserName = o.UserName,
                Password = o.Password,
                AutomaticRecoveryEnabled = true,
                TopologyRecoveryEnabled = true,
                ClientProvidedName = $"{AppDomain.CurrentDomain.FriendlyName}@{Environment.MachineName}"
            };
            _connection = await factory.CreateConnectionAsync(ct);
            log.LogInformation("Connected to RabbitMQ {Host}:{Port}", o.HostName, o.Port);
            return _connection;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null) await _connection.DisposeAsync();
    }
}
