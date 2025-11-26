use std::error::Error;

use tokio_chat::server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let server = server::Server::new("localhost", "8080");
    server.run().await?;
    Ok(())
}
