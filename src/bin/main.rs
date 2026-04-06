use tokio::net::{ TcpListener, TcpStream };
use mini_redis::{ Connection, Frame };
use bytes::Bytes;
use std::{collections::HashMap, sync::{ Arc }};
use tokio::sync::Mutex;

type Db = Arc<Mutex<HashMap<String, Bytes>>>;

#[tokio::main]
async fn main(){
    
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    let map:Db = Arc::new(Mutex::new(HashMap::new()));
    
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let map = map.clone();
        tokio::spawn( async move {
            process(socket, map).await;
        });
    }
}

async fn process(socket: TcpStream, map:Db){
    use mini_redis::Command::{ self, Get, Set};

    let mut connection = Connection::new(socket);

    while let Some(frame) = connection.read_frame().await.unwrap() {
        let response =  match Command::from_frame(frame).unwrap() {
            Set(cmd) => {
                let mut map = map.lock().await;
                map.insert(cmd.key().to_string(), cmd.value().clone());
                Frame::Simple("OK".to_string())
            }
            Get(cmd) =>{
                let map = map.lock().await;
                if let Some(value) = map.get(cmd.key()){
                    Frame::Bulk(value.clone().into())
                } else {
                    Frame::Null
                }
            }
            cmd => panic!("unimplemented {:?}", cmd),
        };

        connection.write_frame(&response).await.unwrap();
    }
}
