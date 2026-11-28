//! Run on the Mac: a stable door to the Godot AI server for the sandbox.
//!
//! Listens on a fixed port (default 8100). For every request it finds the Godot AI server
//! that is running now (the newest capability file whose port answers), replaces the
//! Authorization header with that server's token and forwards the request, streaming the
//! answer back (MCP uses server-sent events). The token never leaves the Mac, and neither the
//! port nor the token changing when the server restarts matters.
//!
//! Usage: godot-proxy [--port 8100] [--bind 127.0.0.1]
//! Env: GODOT_AI_CAPABILITIES overrides the capability directory.
//! Sandbox side: register http://host.docker.internal:PORT/mcp as an HTTP MCP server.
//!
//! A port of tools/godot-ai-proxy.py, std only (no crates), one thread per connection.

use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, SystemTime};

/// Headers that belong to one connection (plus the ones we set ourselves), never forwarded.
const DROP_REQUEST: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "te",
    "upgrade",
    "authorization",
    "host",
    "content-length",
];

/// Refuse absurd request heads and bodies rather than buffer them.
const MAX_HEAD_LINES: usize = 200;
const MAX_BODY: usize = 64 * 1024 * 1024;

fn capability_dir() -> PathBuf {
    if let Some(dir) = env::var_os("GODOT_AI_CAPABILITIES") {
        return PathBuf::from(dir);
    }
    let home = PathBuf::from(env::var_os("HOME").unwrap_or_default());
    let mac = home.join("Library/Application Support/godot-ai/capabilities");
    if mac.is_dir() {
        mac
    } else {
        home.join(".config/godot-ai/capabilities")
    }
}

fn listening(port: u16) -> bool {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&addr, Duration::from_millis(300)).is_ok()
}

/// The string value of the `"http"` key in the capability file's JSON.
fn token_from_json(text: &str) -> Option<String> {
    let after_key = &text[text.find("\"http\"")? + "\"http\"".len()..];
    let after_colon = after_key.trim_start().strip_prefix(':')?.trim_start();
    let mut chars = after_colon.strip_prefix('"')?.chars();
    let mut token = String::new();
    loop {
        match chars.next()? {
            '"' => return Some(token),
            '\\' => match chars.next()? {
                'n' => token.push('\n'),
                't' => token.push('\t'),
                'r' => token.push('\r'),
                'u' => {
                    let hex: String = chars.by_ref().take(4).collect();
                    token.push(char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?);
                }
                other => token.push(other),
            },
            c => token.push(c),
        }
    }
}

/// (port, token) of the newest capability file whose server answers.
fn current_server() -> Option<(u16, String)> {
    let mut files: Vec<(SystemTime, PathBuf)> = fs::read_dir(capability_dir())
        .ok()?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?;
            if !(name.starts_with("http-") && name.ends_with(".json")) {
                return None;
            }
            Some((fs::metadata(&path).ok()?.modified().ok()?, path))
        })
        .collect();
    files.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, path) in files {
        let port: Option<u16> = path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.strip_prefix("http-"))
            .and_then(|s| s.parse().ok());
        let token = fs::read_to_string(&path).ok().and_then(|t| token_from_json(&t));
        if let (Some(port), Some(token)) = (port, token) {
            if listening(port) {
                return Some((port, token));
            }
        }
    }
    None
}

fn plain(client: &mut TcpStream, code: u16, reason: &str, text: &str) {
    let response = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
        text.len()
    );
    let _ = client.write_all(response.as_bytes());
}

struct Request {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

enum ReadError {
    /// The client sent nothing, or hung up: nothing to answer.
    Closed,
    /// Answer with this status and message.
    Bad(u16, &'static str, &'static str),
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Result<Request, ReadError> {
    let mut line = String::new();
    if reader.read_line(&mut line).map_err(|_| ReadError::Closed)? == 0 {
        return Err(ReadError::Closed);
    }
    let mut parts = line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Err(ReadError::Bad(400, "Bad Request", "Malformed request line."));
    };
    let (method, target) = (method.to_string(), target.to_string());

    let mut headers = Vec::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).map_err(|_| ReadError::Closed)? == 0 {
            return Err(ReadError::Closed);
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEAD_LINES {
            return Err(ReadError::Bad(431, "Request Header Fields Too Large", "Too many headers."));
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }

    let header = |wanted: &str| {
        headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, value)| value.as_str())
    };
    if header("transfer-encoding").is_some_and(|v| v.to_ascii_lowercase().contains("chunked")) {
        return Err(ReadError::Bad(411, "Length Required", "Chunked request bodies are not supported."));
    }
    let length: usize = header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    if length > MAX_BODY {
        return Err(ReadError::Bad(413, "Payload Too Large", "Request body too large."));
    }
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body).map_err(|_| ReadError::Closed)?;
    Ok(Request { method, target, headers, body })
}

fn handle(client: TcpStream) {
    let _ = client.set_nodelay(true);
    let Ok(read_half) = client.try_clone() else { return };
    let mut reader = BufReader::new(read_half);
    let mut client = client;

    let request = match read_request(&mut reader) {
        Ok(request) => request,
        Err(ReadError::Closed) => return,
        Err(ReadError::Bad(code, reason, text)) => return plain(&mut client, code, reason, text),
    };
    eprintln!("{} {}", request.method, request.target);

    let Some((port, token)) = current_server() else {
        return plain(
            &mut client,
            502,
            "Bad Gateway",
            "No Godot AI server is running (no capability file with a live port).",
        );
    };
    let mut upstream = match TcpStream::connect(("127.0.0.1", port)) {
        Ok(stream) => stream,
        Err(err) => {
            return plain(
                &mut client,
                502,
                "Bad Gateway",
                &format!("Godot AI server unreachable: {err}"),
            )
        }
    };
    let _ = upstream.set_nodelay(true);

    let mut head = format!("{} {} HTTP/1.1\r\n", request.method, request.target);
    for (name, value) in &request.headers {
        if !DROP_REQUEST.iter().any(|drop| name.eq_ignore_ascii_case(drop)) {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
    }
    head.push_str(&format!("Authorization: Bearer {token}\r\n"));
    head.push_str(&format!("Host: localhost:{port}\r\n"));
    head.push_str("Connection: close\r\n");
    if !request.body.is_empty() || !matches!(request.method.as_str(), "GET" | "HEAD" | "DELETE" | "OPTIONS") {
        head.push_str(&format!("Content-Length: {}\r\n", request.body.len()));
    }
    head.push_str("\r\n");
    if upstream.write_all(head.as_bytes()).and_then(|_| upstream.write_all(&request.body)).is_err() {
        return plain(&mut client, 502, "Bad Gateway", "Godot AI server unreachable: write failed.");
    }

    // If the client goes away while the server is quiet (an idle event stream), close the
    // server side too instead of waiting for the next write to notice.
    if let Ok(upstream_for_watch) = upstream.try_clone() {
        thread::spawn(move || {
            let mut sink = [0u8; 256];
            while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
            let _ = upstream_for_watch.shutdown(Shutdown::Both);
        });
    }

    // The server was told to close the connection, so its answer (status line, headers and
    // body, chunked or not) is relayed byte for byte until it ends.
    let mut buffer = [0u8; 64 * 1024];
    loop {
        match upstream.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if client.write_all(&buffer[..n]).and_then(|_| client.flush()).is_err() {
                    break;
                }
            }
        }
    }
    let _ = client.shutdown(Shutdown::Both);
    let _ = upstream.shutdown(Shutdown::Both);
}

fn main() -> io::Result<()> {
    let mut port: u16 = 8100;
    let mut bind = String::from("127.0.0.1");
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => port = args.next().and_then(|v| v.parse().ok()).unwrap_or_else(|| usage()),
            "--bind" => bind = args.next().unwrap_or_else(|| usage()),
            _ => usage(),
        }
    }
    let listener = TcpListener::bind((bind.as_str(), port))?;
    let found = current_server().map_or_else(|| "none yet".to_string(), |(p, _)| p.to_string());
    println!("proxy on {bind}:{port}; Godot AI server: {found}");
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                thread::spawn(move || handle(stream));
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
    Ok(())
}

fn usage() -> ! {
    eprintln!("usage: godot-proxy [--port 8100] [--bind 127.0.0.1]");
    std::process::exit(2);
}
