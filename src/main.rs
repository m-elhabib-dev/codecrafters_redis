#![allow(unused_imports)]
use std::{io::Read, io::Write, net::TcpListener};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    loop {
        let stream = listener.accept();

        match stream {
            Ok((mut stream, _)) => {
                let mut buf = [0; 512];
                loop {
                    let bytes_read = stream.read(&mut buf).unwrap();
                    if bytes_read == 0 {
                        break;
                    }

                    stream.write_all(b"+PONG\r\n").unwrap()uuu;
                }
            }

            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
