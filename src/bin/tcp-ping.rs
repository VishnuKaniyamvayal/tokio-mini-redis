use tokio::net::TcpStream;
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut stream = TcpStream::connect("127.0.0.1:6142").await?;
    println!("Connected to echo server");

    stream.write_all(b"hello from tcp-ping!\n").await?;
    println!("Sent: hello from tcp-ping!");

    // Shut down the write half so the server knows we're done
    stream.shutdown().await?;

    let mut buf = String::new();
    stream.read_to_string(&mut buf).await?;
    println!("Received: {}", buf);

    Ok(())
}