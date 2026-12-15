use std::io;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let upstream = std::env::args()
        .nth(1)
        .ok_or_else(|| io::Error::other("usage: mongo_fault_proxy UPSTREAM_IP:PORT"))?;
    fault_harness::proxy::run_stdio(upstream.parse()?).await?;
    Ok(())
}
