using Campaign.Api;
using Microsoft.EntityFrameworkCore;
using Notification.Infrastructure.Data;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<NotificationDbContext>(o =>
    o.UseNpgsql(builder.Configuration.GetConnectionString("NotificationDb")));

var app = builder.Build();

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<NotificationDbContext>().Database.EnsureCreated();

app.MapGet("/", () => "Campaign API is running");
app.MapCampaignEndpoints();

app.Run();
