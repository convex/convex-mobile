use std::fmt;

use tracing::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::{layer::Context, Layer};

/// At `Trace`, tungstenite logs the user's sign-in token.
#[cfg(not(target_os = "ios"))]
const MAX_LOG_CRATE_LEVEL: log::LevelFilter = log::LevelFilter::Debug;

/// Drops the line in which convex 0.11.1 logs the user's sign-in token.
struct HideSignInToken;

impl<S: Subscriber> Layer<S> for HideSignInToken {
    fn event_enabled(&self, event: &Event<'_>, _: Context<'_, S>) -> bool {
        let mut message = Message::default();
        event.record(&mut message);
        !message.0.starts_with("Sending Authenticate")
    }
}

#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Initialize platform-specific logging
/// Should be called once
pub fn init_logging() {
    #[cfg(target_os = "android")]
    init_android_logging();

    #[cfg(target_os = "ios")]
    init_ios_logging();

    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    init_default_logging();
}

#[cfg(target_os = "android")]
fn init_android_logging() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    // Initialize Android logger
    android_logger::init_once(
        android_logger::Config::default()
            .with_max_level(MAX_LOG_CRATE_LEVEL)
            .with_tag("ConvexMobile"),
    );

    // Create a tracing subscriber that forwards to Android logcat
    let android_layer =
        tracing_android::layer("ConvexMobile").expect("Failed to create Android tracing layer");

    let subscriber = Registry::default()
        .with(android_layer)
        .with(HideSignInToken);

    tracing::subscriber::set_global_default(subscriber).expect("Failed to set tracing subscriber");
}

#[cfg(target_os = "ios")]
fn init_ios_logging() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    // Create a tracing subscriber that forwards to iOS os_log
    let oslog_layer = tracing_oslog::OsLogger::new("dev.convex.ConvexMobile", "default");

    let subscriber = Registry::default().with(oslog_layer).with(HideSignInToken);

    tracing::subscriber::set_global_default(subscriber).expect("Failed to set tracing subscriber");
}

#[cfg(not(any(target_os = "android", target_os = "ios")))]
fn init_default_logging() {
    use tracing::Level;
    use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt};

    // For development/testing on desktop
    fmt()
        .with_max_level(Level::TRACE)
        .finish()
        .with(HideSignInToken)
        .init();
    log::set_max_level(MAX_LOG_CRATE_LEVEL);
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, io, sync::Arc};

    use anyhow::Context;
    use convex::ConvexClient;
    use futures::StreamExt;
    use parking_lot::Mutex;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;
    use tracing::Level;
    use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt};

    use super::{HideSignInToken, MAX_LOG_CRATE_LEVEL};

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_sign_in_token_is_not_logged() -> anyhow::Result<()> {
        const TOKEN: &str = "header.payload.signature";
        let log = Log::default();
        let writer = log.clone();
        let _guard = fmt()
            .with_max_level(Level::TRACE)
            .with_writer(move || writer.clone())
            .finish()
            .with(HideSignInToken)
            .set_default();
        log::set_max_level(MAX_LOG_CRATE_LEVEL);

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let mut socket = accept_async(listener.accept().await?.0).await?;
            let mut received = String::new();
            while !received.contains("messages:list") {
                let message = socket.next().await.context("disconnected")??;
                received += message.to_text()?;
            }
            anyhow::Ok(received)
        });
        let mut client = ConvexClient::new(&url).await?;
        client.set_auth(Some(TOKEN.into())).await;
        client.subscribe("messages:list", BTreeMap::new()).await?;
        assert!(server.await??.contains(TOKEN));

        let log = String::from_utf8(log.0.lock().clone())?;
        let token_in_hex: String = TOKEN.bytes().map(|byte| format!("{byte:02x}")).collect();
        assert!(log.contains("Sending ModifyQuerySet"));
        assert!(!log.contains(TOKEN));
        assert!(!log.contains(&token_in_hex));
        Ok(())
    }
}
