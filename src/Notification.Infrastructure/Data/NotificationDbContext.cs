using Microsoft.EntityFrameworkCore;

namespace Notification.Infrastructure.Data;

public class NotificationDbContext(DbContextOptions<NotificationDbContext> options) : DbContext(options)
{
    public DbSet<Campaign> Campaigns => Set<Campaign>();
    public DbSet<Delivery> Deliveries => Set<Delivery>();
    public DbSet<Contact> Contacts => Set<Contact>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Campaign>(e =>
        {
            e.Property(x => x.Name).HasMaxLength(200);
            e.Property(x => x.Title).HasMaxLength(200);
            e.Property(x => x.Channel).HasConversion<string>().HasMaxLength(20);
        });

        b.Entity<Delivery>(e =>
        {
            e.Property(x => x.Recipient).HasMaxLength(200);
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(20);
            e.HasIndex(x => new { x.CampaignId, x.Status });
        });

        b.Entity<Contact>().HasData(
            new Contact { Id = 1, Name = "Nguyễn Văn An", Email = "an.nv@example.com", Phone = "0912000001", Group = "SinhVien" },
            new Contact { Id = 2, Name = "Trần Thị Bình", Email = "binh.tt@example.com", Phone = "0912000002", Group = "SinhVien" },
            new Contact { Id = 3, Name = "Lê Văn Cường", Email = "cuong.lv@example.com", Phone = "0912000003", Group = "SinhVien" },
            new Contact { Id = 4, Name = "Phạm Thị Dung", Email = "dung.pt@example.com", Phone = "0912000004", Group = "SinhVien" },
            new Contact { Id = 5, Name = "Hoàng Văn Em", Email = "em.hv@example.com", Phone = "0912000005", Group = "SinhVien" },
            new Contact { Id = 6, Name = "Vũ Thị Giang", Email = "giang.vt@example.com", Phone = "0912000006", Group = "SinhVien" },
            new Contact { Id = 7, Name = "Đặng Văn Hùng", Email = "hung.dv@example.com", Phone = "0912000007", Group = "SinhVien" },
            new Contact { Id = 8, Name = "Bùi Thị Lan", Email = "lan.bt@example.com", Phone = "0912000008", Group = "SinhVien" },
            new Contact { Id = 9, Name = "ThS. Ngô Văn Minh", Email = "minh.nv@example.com", Phone = "0988000001", Group = "GiangVien" },
            new Contact { Id = 10, Name = "TS. Đỗ Thị Ngọc", Email = "ngoc.dt@example.com", Phone = "0988000002", Group = "GiangVien" },
            // Địa chỉ sai định dạng để minh họa trường hợp gửi thất bại.
            new Contact { Id = 11, Name = "Tài khoản lỗi 1", Email = "khong-hop-le", Phone = "abc", Group = "LoiTest" },
            new Contact { Id = 12, Name = "Tài khoản lỗi 2", Email = "sai@", Phone = "12", Group = "LoiTest" });
    }
}
