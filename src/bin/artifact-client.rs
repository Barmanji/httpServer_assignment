#[path = "../client.rs"]
mod client;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    client::run().await
}
