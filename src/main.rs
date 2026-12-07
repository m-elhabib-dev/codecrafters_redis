#![allow(unused_imports)]
use std::io::Write;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    println!("server started...");
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    loop {
        let stream = listener.accept().await;

        match stream {
            Ok((mut stream, _)) => {
                println!("accepted new connection");
                tokio::spawn(async move {
                    let mut buf = [0; 512];
                    loop {
                        let bytes_read = stream.read(&mut buf).await.unwrap();
                        if bytes_read == 0 {
                            break;
                        }
                        let input = std::str::from_utf8(&buf[..bytes_read]).unwrap();
                        let parts: Vec<&str> = input.split("\r\n").collect();
                        let command = parts[2].to_uppercase();
                        let args: Vec<&str> = parts[4..]
                            .iter()
                            .step_by(2)
                            .copied()
                            .filter(|s| !s.is_empty())
                            .collect();
                        match command.as_str() {
                            "PING" => stream.write_all(b"+PONG\r\n").await.unwrap(),
                            "ECHO" => {
                                let arg = args[0];
                                let response = format!("${}\r\n{}\r\n", arg.len(), arg);
                                stream.write_all(response.as_bytes()).await.unwrap()
                            }
                            _ => todo!(),
                        }
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
