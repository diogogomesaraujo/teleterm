use tokio::sync::mpsc;

pub mod client;
pub mod server;

type Tx = mpsc::UnboundedSender<String>;

type Rx = mpsc::UnboundedReceiver<String>;
