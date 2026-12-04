using System.Text.Json.Serialization;

namespace Notification.Contracts;

[JsonConverter(typeof(JsonStringEnumConverter<NotificationChannel>))]
public enum NotificationChannel { Email, Sms }

[JsonConverter(typeof(JsonStringEnumConverter<DeliveryStatus>))]
public enum DeliveryStatus { Pending, Sent, Failed }

[JsonConverter(typeof(JsonStringEnumConverter<CampaignStatus>))]
public enum CampaignStatus { Draft, Running, Completed, CompletedWithErrors }
