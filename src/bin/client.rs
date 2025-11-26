use std::error::Error;

use tokio_chat::client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = client::Client::new("localhost", "8080");
    client.run().await?;
    Ok(())
}
