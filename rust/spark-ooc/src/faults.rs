//! Opt-in crash injection for native integration tests. Disabled in releases.
pub fn checkpoint(name: &str) {
    #[cfg(feature = "test-hooks")]
    if std::env::var("SPARK_OOC_FAULT").is_ok_and(|value| value == name) {
        std::process::exit(86);
    }
    #[cfg(not(feature = "test-hooks"))]
    let _ = name;
}
pub fn io_failure(name: &str) -> std::io::Result<()> {
    #[cfg(feature = "test-hooks")]
    if std::env::var("SPARK_OOC_FAULT").is_ok_and(|value| value == name) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "injected disk full",
        ));
    }
    #[cfg(not(feature = "test-hooks"))]
    let _ = name;
    Ok(())
}
