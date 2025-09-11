use crate::{Rx, Tx};
use futures::{SinkExt, StreamExt};
use std::{collections::HashMap, error::Error, net::SocketAddr, sync::Arc};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, mpsc},
};
use tokio_util::codec::{Framed, LinesCodec};

#[derive(Clone)]
pub struct Server {
    ip_address: String,
    port: String,
    addresses: HashMap<SocketAddr, Tx>,
}

pub struct Participant {
    receiver: Rx,
    sender: Tx,
    address: SocketAddr,
}

impl Server {
    pub fn new(ip_address: &str, port: &str) -> Self {
        Self {
            ip_address: ip_address.to_string(),
            port: port.to_string(),
            addresses: HashMap::new(),
        }
    }

    pub async fn broadcast(&mut self, sender: &SocketAddr, message: &str) {
        for participant in self.addresses.iter_mut() {
            if &*participant.0 != sender {
                let _ = participant.1.send(message.to_string());
            }
        }
    }

    async fn handle(
        stream: TcpStream,
        address: SocketAddr,
        server: Arc<Mutex<Self>>,
    ) -> Result<(), Box<dyn Error>> {
        let lines = Framed::new(stream, LinesCodec::new());
        let (mut writer, mut reader) = lines.split();
        let (tx, rx) = mpsc::unbounded_channel::<String>();

        let mut participant = Participant {
            receiver: rx,
            sender: tx,
            address,
        };
        {
            let mut server = server.lock().await;
            server.addresses.insert(address, participant.sender);
        }

        loop {
            tokio::select! {
                Some(msg) = participant.receiver.recv() => {
                    writer.send(msg).await?;
                }
                Some(Ok(msg)) = reader.next() => {
                    server.lock().await.broadcast(&participant.address, &msg).await;
                }
            }
        }
    }

    pub async fn run(&self) -> Result<(), Box<dyn Error>> {
        let address = match self.port.as_str() {
            "" => self.ip_address.clone(),
            _ => format!("{}:{}", self.ip_address, self.port),
        };

        let listener = TcpListener::bind(address).await?;
        let server = Arc::new(Mutex::new(self.clone()));

        println!("Server running on port {}", self.port);

        let mut handles = vec![];

        loop {
            let (stream, address) = listener.accept().await?;
            let server = server.clone();

            let handle = tokio::spawn(async move {
                if let Err(e) = Self::handle(stream, address, server).await {
                    eprintln!("{e}");
                };
            });

            handles.push(handle);
        }
    }
}
