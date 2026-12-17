use notify_rust::Urgency;

/// Отправить десктопное уведомление через D-Bus.
/// Если D-Bus недоступен — не падаем, пишем предупреждение в stderr.
pub fn send_notification(summary: &str, body: &str, is_error: bool) {
    let mut notification = notify_rust::Notification::new();
    notification.summary(summary).body(body).appname("vltr");
    if is_error {
        notification.urgency(Urgency::Critical);
    }

    if let Err(err) = notification.show() {
        eprintln!("warning: не удалось отправить уведомление (D-Bus недоступен): {err}");
    }
}
