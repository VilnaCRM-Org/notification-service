use std::time::Duration;

use super::CloseWindow;

#[test]
fn holds_the_grace_and_the_lookback() {
    let window = CloseWindow::new(Duration::from_secs(30), Duration::from_mins(15));
    assert_eq!(window.grace, Duration::from_secs(30));
    assert_eq!(window.lookback, Duration::from_mins(15));
}
