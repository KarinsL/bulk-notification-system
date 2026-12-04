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
app.MapHub<CampaignHub>(HubEvents.HubPath);

app.Run();
