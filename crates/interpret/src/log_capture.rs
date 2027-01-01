use std::sync::OnceLock;

use tracing::{
    Dispatch, Subscriber,
    subscriber::{DefaultGuard, NoSubscriber},
};

/// Makes `subscriber` the thread's default, as `tracing::subscriber::set_default` does, and stops
/// other test threads from switching its log lines off. While one subscriber is alive, tracing
/// asks only the thread that first reaches a log line whether anyone wants it, and caches the
/// answer for every thread. With a second one that is never dropped, it asks all of them.
pub(crate) fn capture_logs(subscriber: impl Subscriber + Send + Sync + 'static) -> DefaultGuard {
    static SECOND: OnceLock<Dispatch> = OnceLock::new();
    SECOND.get_or_init(|| Dispatch::new(NoSubscriber::default()));
    tracing::subscriber::set_default(subscriber)
}

#[test]
fn a_line_another_thread_reaches_first_is_captured() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn log_line() {
        tracing::info!("logged on two threads");
    }

    let written = Arc::new(AtomicUsize::new(0));
    let _guard = capture_logs(
        tracing_subscriber::fmt()
            .with_writer({
                let written = Arc::clone(&written);
                move || {
                    written.fetch_add(1, Ordering::SeqCst);
                    std::io::sink()
                }
            })
            .finish(),
    );
    std::thread::spawn(log_line)
        .join()
        .expect("the other thread logs without a subscriber");
    log_line();
    assert_eq!(written.load(Ordering::SeqCst), 1);
}
