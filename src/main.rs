use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, oneshot};
use tokio::time::{sleep, timeout};

enum Value {
    String(String),
    List(Vec<String>),
    Stream(Vec<StreamItem>),
}

struct StreamItem {
    id: (u64, u64),
    fields: Vec<(String, String)>,
}

#[derive(Default)]
struct Db {
    data: HashMap<String, Value>,
    waiters: HashMap<String, VecDeque<oneshot::Sender<String>>>,
}

type Storage = Arc<Mutex<Db>>;

const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    println!("server started...");
    let storage = Storage::default();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                println!("accepted new connection");
                tokio::spawn(handle_connection(stream, Arc::clone(&storage)));
            }
            Err(e) => println!("error: {e}"),
        }
    }
}

fn parse_command(input: &str) -> (String, Vec<String>) {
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

async fn handle_connection(mut stream: TcpStream, storage: Storage) {
    let mut buf = [0; 512];
    loop {
        let bytes_read = stream.read(&mut buf).await.unwrap();
        if bytes_read == 0 {
            break;
        }
        let input = String::from_utf8_lossy(&buf[..bytes_read]);
        let (command, args) = parse_command(&input);
        let response = match command.as_str() {
            "PING" => "+PONG\r\n".to_string(),
            "ECHO" => format!("${}\r\n{}\r\n", args[0].len(), args[0]),

            "SET" => {
                let key = args[0].clone();
                let value = args[1].clone();
                if args.len() > 3 {
                    let amount = args[3].trim().parse::<u64>().unwrap();
                    let ttl = match args[2].to_uppercase().as_str() {
                        "EX" => Duration::from_secs(amount),
                        "PX" => Duration::from_millis(amount),
                        _ => todo!(),
                    };
                    let (storage, key) = (storage.clone(), key.clone());
                    tokio::spawn(async move {
                        sleep(ttl).await;
                        storage.lock().await.data.remove(&key);
                    });
                }
                storage.lock().await.data.insert(key, Value::String(value));
                "+OK\r\n".to_string()
            }
            "GET" => match storage.lock().await.data.get(&args[0]) {
                Some(Value::String(value)) => format!("${}\r\n{}\r\n", value.len(), value),
                Some(Value::List(_)) => WRONGTYPE.to_string(),
                Some(Value::Stream(_)) => WRONGTYPE.to_string(),

                None => "$-1\r\n".to_string(),
            },
            "RPUSH" => {
                let mut db = storage.lock().await;
                let response = match db
                    .data
                    .entry(args[0].clone())
                    .or_insert_with(|| Value::List(Vec::new()))
                {
                    Value::List(list) => {
                        list.extend_from_slice(&args[1..]);
                        format!(":{}\r\n", list.len())
                    }
                    Value::String(_) => WRONGTYPE.to_string(),
                    Value::Stream(_) => WRONGTYPE.to_string(),
                };
                serve_waiters(&mut db, &args[0]);
                response
            }
            "LPUSH" => {
                let mut db = storage.lock().await;
                let response = match db
                    .data
                    .entry(args[0].clone())
                    .or_insert_with(|| Value::List(Vec::new()))
                {
                    Value::List(list) => {
                        for arg in &args[1..] {
                            list.insert(0, arg.to_string());
                        }
                        format!(":{}\r\n", list.len())
                    }
                    Value::String(_) => WRONGTYPE.to_string(),
                    Value::Stream(_) => WRONGTYPE.to_string(),
                };
                serve_waiters(&mut db, &args[0]);
                response
            }
            "LRANGE" => {
                let db = storage.lock().await;
                let start = args[1].parse::<i64>().unwrap();
                let end = args[2].parse::<i64>().unwrap();

                match db.data.get(&args[0]) {
                    Some(Value::List(items)) => {
                        encode_resp_array(&items[lrange_bounds(start, end, items.len())])
                    }
                    Some(_) => WRONGTYPE.to_string(),
                    None => encode_resp_array(&[]),
                }
            }
            "LLEN" => {
                let storage = storage.lock().await;
                match storage.data.get(&args[0]) {
                    Some(Value::List(items)) => {
                        format!(":{}\r\n", items.len())
                    }
                    Some(_) => WRONGTYPE.to_string(),
                    None => ":0\r\n".to_string(),
                }
            }
            "LPOP" => {
                let mut storage = storage.lock().await;
                match storage.data.get_mut(&args[0]) {
                    Some(Value::List(items)) => {
                        if items.is_empty() {
                            "$-1\r\n".to_string()
                        } else {
                            if args.len() > 1 {
                                let end = args[1].parse::<usize>().unwrap();
                                let s: Vec<String> = items.drain(0..end).collect();
                                encode_resp_array(&s)
                            } else {
                                let s = items.remove(0);
                                format!("${}\r\n{}\r\n", s.len(), s)
                            }
                        }
                    }
                    Some(_) => WRONGTYPE.to_string(),
                    None => "$-1\r\n".to_string(),
                }
            }
            // I used Claude too much on this command, may I come later and see it easy
            "BLPOP" => blpop(&storage, &args[0], args[1].parse().unwrap()).await,
            // STREAMS
            "TYPE" => match storage.lock().await.data.get(&args[0]) {
                Some(Value::String(_)) => "+string\r\n".to_string(),
                Some(Value::List(_)) => "+list\r\n".to_string(),
                Some(Value::Stream(_)) => "+stream\r\n".to_string(),

                None => "+none\r\n".to_string(),
            },
            "XADD" => {
                if args.len() > 2 && args.len() % 2 == 0 {
                    match parse_id(&args[1]) {
                        None => "-ERR Invalid stream ID specified as stream command argument\r\n"
                            .to_string(),
                        Some((0, 0)) => {
                            "-ERR The ID specified in XADD must be greater than 0-0\r\n".to_string()
                        }
                        Some(id) => {
                            let fields: Vec<_> = args[2..]
                                .chunks_exact(2)
                                .map(|p| (p[0].clone(), p[1].clone()))
                                .collect();
                            let mut db = storage.lock().await;
                            match db
                                .data
                                .entry(args[0].clone())
                                .or_insert_with(|| Value::Stream(Vec::new()))
                            {
                                Value::Stream(stream) => {
                                    if stream.last().is_some_and(|last| id <= last.id) {
                                        "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".to_string()
                                    } else {
                                        stream.push(StreamItem { id, fields });
                                        let id = format!("{}-{}", id.0, id.1);
                                        format!("${}\r\n{}\r\n", id.len(), id)
                                    }
                                }
                                _ => WRONGTYPE.to_string(),
                            }
                        }
                    }
                } else {
                    "-ERR wrong number of arguments for 'xadd' command\r\n".to_string()
                }
            }
            _ => "-ERR unknown command\r\n".to_string(),
        };
        stream.write_all(response.as_bytes()).await.unwrap();
    }
}

fn encode_resp_array(items: &[String]) -> String {
    let mut response = format!("*{}\r\n", items.len());

    for item in items {
        response.push_str(&format!("${}\r\n{}\r\n", item.len(), item));
    }

    response
}

fn lrange_bounds(start: i64, end: i64, len: usize) -> std::ops::Range<usize> {
    let len = len as i64;
    let start = if start < 0 {
        (start + len).max(0)
    } else {
        start.min(len)
    };
    let end = if end < 0 { (end + len).max(0) } else { end };

    let end = end.saturating_add(1).clamp(start, len);
    start as usize..end as usize
}

async fn blpop(storage: &Storage, key: &str, secs: f64) -> String {
    let mut rx = {
        let mut db = storage.lock().await;
        match db.data.get_mut(key) {
            Some(Value::List(list)) if !list.is_empty() => {
                let item = list.remove(0);
                return encode_resp_array(&[key.to_string(), item]);
            }
            Some(Value::String(_)) => return WRONGTYPE.to_string(),
            _ => {}
        }
        let (tx, rx) = oneshot::channel();
        db.waiters.entry(key.to_string()).or_default().push_back(tx);
        rx
    };
    let received = if secs == 0.0 {
        (&mut rx).await.ok()
    } else {
        match timeout(Duration::from_secs_f64(secs), &mut rx).await {
            Ok(result) => result.ok(),
            Err(_) => {
                let _db = storage.lock().await;
                rx.try_recv().ok()
            }
        }
    };
    match received {
        Some(item) => encode_resp_array(&[key.to_string(), item]),
        None => "*-1\r\n".to_string(),
    }
}

fn serve_waiters(db: &mut Db, key: &str) {
    let Some(Value::List(list)) = db.data.get_mut(key) else {
        return;
    };
    let Some(queue) = db.waiters.get_mut(key) else {
        return;
    };

    while !list.is_empty() {
        let Some(tx) = queue.pop_front() else { break };
        if let Err(item) = tx.send(list.remove(0)) {
            list.insert(0, item);
        }
    }
}

fn parse_id(s: &str) -> Option<(u64, u64)> {
    let (millis, seq) = s.split_once('-')?;
    let millis = millis.parse::<u64>().ok()?;
    let seq = seq.parse::<u64>().ok()?;
    Some((millis, seq))
}
