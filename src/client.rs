use std::error::Error;

use futures::SinkExt;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader, stdin},
    net::TcpStream,
};
use tokio_stream::StreamExt;
use tokio_util::codec::{Framed, LinesCodec};

pub struct Client {
    server_ip_address: String,
    server_port: String,
}

impl Client {
    pub fn new(server_ip_address: &str, server_port: &str) -> Self {
        Self {
            server_ip_address: server_ip_address.to_string(),
            server_port: server_port.to_string(),
        }
    }

    pub async fn run(&self) -> Result<(), Box<dyn Error>> {
        let address = match self.server_port.as_str() {
            "" => self.server_ip_address.clone(),
            _ => format!("{}:{}", self.server_ip_address, self.server_port),
        };

        let stream = TcpStream::connect(address).await?;
        let mut lines = Framed::new(stream, LinesCodec::new());

        let mut stdin = BufReader::new(stdin()).lines();

        loop {
            tokio::select! {
                Some(Ok(line)) = lines.next() => {
                    println!("{}", line);
                }
                Ok(Some(line)) = stdin.next_line() => {
                    lines.send(line).await.unwrap();
                }
            }
        }
    }
}
