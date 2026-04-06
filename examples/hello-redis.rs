
use mini_redis::{ client, Result };

#[tokio::main]
async fn main() -> Result<()> {
    let mut client = client::connect("127.0.0.1:6379").await?;

    client.set("hello", "World".into()).await?;

    let result = client.get("hello").await?;

    println!("the value we got is: {:?}", result.unwrap());

    Ok(())
}
