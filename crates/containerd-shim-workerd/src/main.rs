mod linux_shim;

#[tokio::main]
async fn main() {
    #[cfg(target_os = "linux")]
    {
        linux_shim::run_containerd_shim().await;
    }

    #[cfg(not(target_os = "linux"))]
    {
        eprintln!(
            "containerd-shim-workerd-v1 is a Linux containerd Runtime v2 shim (io.containerd.workerd.v1).\n\
             Build and run on Linux (e.g. K3s + containerd v2), or run `cargo test --workspace` for cross-platform unit tests."
        );
        std::process::exit(1);
    }
}
