namespace Notification.Contracts;

public enum NotificationChannel { Email, Sms }

public enum DeliveryStatus { Pending, Sent, Failed }

public enum CampaignStatus { Draft, Running, Completed, CompletedWithErrors }
