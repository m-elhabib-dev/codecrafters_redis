#![allow(unused_imports)]
use std::collections::HashMap;
use std::fmt::format;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::time::sleep;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    println!("server started...");
    let storage = Arc::new(Mutex::new(HashMap::new()));
    loop {
        let stream = listener.accept().await;
        let storage = Arc::clone(&storage);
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
                        let input = String::from_utf8_lossy(&buf[..bytes_read]).to_string();
                        let (command, args) = handle_command_args(input);
                        match command.as_str() {
                            "PING" => stream.write_all(b"+PONG\r\n").await.unwrap(),
                            "ECHO" => {
                                let arg = &args[0];
                                let response = format!("${}\r\n{}\r\n", arg.len(), arg);
                                stream.write_all(response.as_bytes()).await.unwrap()
                            }
                            "SET" => {
                                let key = args[0].clone();
                                let value = args[1].clone();
                                if args.len() > 3 {
                                    let k = key.clone();
                                    let s = storage.clone();
                                    match args[2].to_uppercase().as_str() {
                                        "EX" => {
                                            let secs = args[3].trim().parse::<u64>().unwrap();
                                            tokio::spawn(async move {
                                                let storage = Arc::clone(&s);
                                                sleep(Duration::from_secs(secs)).await;
                                                storage.lock().await.remove(&k);
                                            });
                                        }
                                        "PX" => {
                                            let millis = args[3].trim().parse::<u64>().unwrap();
                                            tokio::spawn(async move {
                                                let storage = Arc::clone(&s);
                                                sleep(Duration::from_millis(millis)).await;
                                                storage.lock().await.remove(&k);
                                            });
                                        }
                                        _ => todo!(),
                                    }
                                }
                                storage.lock().await.insert(key, value);
                                stream.write_all(b"+OK\r\n").await.unwrap()
                            }
                            "GET" => {
                                let key = &args[0];
                                println!("Key: {key}");
                                let response = match storage.lock().await.get(key) {
                                    Some(value) => {
                                        println!("value: {value}");
                                        format!("${}\r\n{}\r\n", value.len(), value)
                                    }
                                    None => String::from("$-1\r\n"),
                                };
                                if let Err(e) = stream.write_all(response.as_bytes()).await {
                                    eprintln!("Failed to send response: {e}");
                                }
                            }
                            "RPUSH" => {
                                let key = args[0].clone();
                                let first_value = args[1].clone();
                                match storage.lock().await.get_mut(&key) {
                                    Some(current) => {
                                        let value = match args.len() > 2 {
                                            true => {
                                                let mut result = String::new();
                                                for i in 1..args.len() {
                                                    // TODO: handle if user appended a string ends
                                                    // with comma
                                                    result.push_str(&args[i].clone());
                                                    result.push(',');
                                                }

                                                result = format!("{current}{result}");

                                                println!("existed result {result}");
                                                result
                                            }
                                            false => {
                                                if current.ends_with(',') {
                                                    format!("{current}{first_value},")
                                                } else {
                                                    format!("{current},{first_value},")
                                                }
                                            }
                                        };
                                        *current = value.clone();
                                        let items: Vec<&str> =
                                            value.split(',').filter(|s| !s.is_empty()).collect();
                                        let resp = format!(":{}\r\n", items.len());
                                        stream.write_all(resp.as_bytes()).await.unwrap();
                                    }
                                    None => {
                                        let k = key.clone();
                                        let s = storage.clone();
                                        let value = match args.len() > 2 {
                                            true => {
                                                let mut result = String::new();
                                                for i in 1..args.len() {
                                                    result.push_str(&args[i].clone());
                                                    result.push(',');
                                                }
                                                println!("new result {result}");
                                                result
                                            }
                                            false => format!("{},", first_value.clone()),
                                        };
                                        let v = value.clone();
                                        tokio::spawn(async move {
                                            let storage = Arc::clone(&s);
                                            storage.lock().await.insert(k, value);
                                        });
                                        let items: Vec<&str> =
                                            v.split(',').filter(|s| !s.is_empty()).collect();
                                        let resp = format!(":{}\r\n", items.len());
                                        stream.write_all(resp.as_bytes()).await.unwrap();
                                    }
                                }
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

fn handle_command_args(input: String) -> (String, Vec<String>) {
    let parts: Vec<&str> = input.split("\r\n").collect();
    let command = parts[2].to_uppercase();
    let args: Vec<String> = parts[4..]
        .iter()
        .step_by(2)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect();
    (command, args)
}
