namespace Notification.Worker;

public class WorkerOptions
{
    /// <summary>Số job tối đa broker giao cho một worker khi chưa ack (BasicQos).</summary>
    public ushort PrefetchCount { get; set; } = 5;
}
