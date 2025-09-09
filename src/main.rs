use std::error::Error;

use teleterm::server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let server = server::Server::new("localhost", Some(8293));
    server.run().await?;
    Ok(())
}
