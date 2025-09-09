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
    port: Option<String>,
    addresses: HashMap<SocketAddr, Tx>,
}

pub struct Participant {
    receiver: Rx,
    sender: Tx,
    address: SocketAddr,
}

impl Server {
    pub fn new(ip_address: &str, port: Option<u32>) -> Self {
        Self {
            ip_address: ip_address.to_string(),
            port: match port {
                Some(p) => Some(p.to_string()),
                None => None,
            },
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

        // add participant to the server
        let mut participant = Participant {
            receiver: rx,
            sender: tx.clone(),
            address,
        };
        {
            let mut server = server.lock().await;
            server.addresses.insert(address, tx.clone());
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
        // initialize the socket
        let address = match &self.port {
            Some(p) => format!("{}:{}", self.ip_address, p),
            None => self.ip_address.clone(),
        };
        let listener = TcpListener::bind(address).await?;

        // create the server instance that will be shared between threads
        let server = Arc::new(Mutex::new(self.clone()));

        // initialize the thread handler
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
