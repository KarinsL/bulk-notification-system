using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Notification.Infrastructure.Data;

public static class DbSetup
{
    /// <summary>Đăng ký DbContext dùng chung cho Campaign.Api và Notification.Worker.</summary>
    public static IServiceCollection AddNotificationDb(this IServiceCollection services, string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("Thiếu cấu hình ConnectionStrings:NotificationDb.");

        return services.AddDbContext<NotificationDbContext>(o => o.UseNpgsql(connectionString));
    }
}
