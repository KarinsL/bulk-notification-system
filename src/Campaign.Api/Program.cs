using Campaign.Api;
using Microsoft.EntityFrameworkCore;
using Notification.Contracts;
using Notification.Infrastructure.Data;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<NotificationDbContext>(o =>
    o.UseNpgsql(builder.Configuration.GetConnectionString("NotificationDb")));
builder.Services.AddSignalR();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<NotificationDbContext>().Database.EnsureCreated();

app.MapGet("/", () => "Campaign API is running");
app.MapCampaignEndpoints();
app.MapGet("/contacts", async (string? group, NotificationDbContext db) =>
    await db.Contacts.AsNoTracking()
        .Where(c => group == null || c.Group == group)
        .OrderBy(c => c.Id)
        .Select(c => new ContactDto(c.Id, c.Name, c.Email, c.Phone, c.Group))
        .ToListAsync());
app.MapHub<CampaignHub>(HubEvents.HubPath);

app.Run();
