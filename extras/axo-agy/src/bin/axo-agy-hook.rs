//! Ultra-fast zero-runtime hook forwarder invoked by `agy`'s `axo-bridge` plugin.
//!
//! Reads the full hook JSON payload from stdin, forwards it over loopback HTTP/1.1
//! to `AXO_BRIDGE_URL/v1/hook/<event>` with `X-Axo-Token`, and prints the JSON
//! response (or `{}` on any missing env, timeout, or transport failure) before
//! exiting `0`.

use std::env;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::str::FromStr;
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const IO_TIMEOUT: Duration = Duration::from_millis(2500);
const MAX_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;

fn main() {
    // Always drain stdin completely before returning so agy's hook runner never gets SIGPIPE.
    let mut stdin_body = Vec::new();
    let _ = io::stdin().read_to_end(&mut stdin_body);

    let reply = run(&stdin_body).unwrap_or_else(|| "{}".to_owned());
    let mut stdout = io::stdout().lock();
    let _ = stdout.write_all(reply.as_bytes());
    let _ = stdout.write_all(b"\n");
    let _ = stdout.flush();
}

fn run(body: &[u8]) -> Option<String> {
    let raw_url = env::var("AXO_BRIDGE_URL").ok()?;
    let url = raw_url.trim();
    if url.is_empty() {
        return None;
    }

    let token = env::var("AXO_BRIDGE_TOKEN").unwrap_or_default();
    if token.contains('\r') || token.contains('\n') {
        return None;
    }

    let event = sanitize_event(env::args().nth(1).as_deref().unwrap_or("unknown"));
    let (addr, host_header) = parse_loopback_http_url(url)?;

    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT).ok()?;
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));

    let mut request = Vec::with_capacity(256 + body.len());
    let _ = write!(
        request,
        "POST /v1/hook/{event} HTTP/1.1\r\nHost: {host_header}\r\nContent-Type: application/json\r\n"
    );
    if !token.is_empty() {
        let _ = write!(request, "X-Axo-Token: {token}\r\n");
    }
    let _ = write!(
        request,
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    request.extend_from_slice(body);

    stream.write_all(&request).ok()?;
    stream.flush().ok()?;

    let mut response = Vec::new();
    match stream.take(MAX_RESPONSE_BYTES).read_to_end(&mut response) {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::ConnectionReset && !response.is_empty() => {}
        Err(_) => return None,
    }

    parse_http_json_response(&response)
}

fn sanitize_event(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .collect();
    if cleaned.is_empty() {
        "unknown".to_owned()
    } else {
        cleaned
    }
}

fn parse_loopback_http_url(url: &str) -> Option<(SocketAddr, String)> {
    let rest = url.strip_prefix("http://")?;
    let host_port = match rest.split_once('/') {
        Some((authority, "")) => authority,
        Some(_) => return None,
        None => rest,
    };
    let addr = SocketAddr::from_str(host_port).ok()?;
    if !addr.ip().is_loopback() {
        return None;
    }
    Some((addr, host_port.to_owned()))
}

fn parse_http_json_response(raw: &[u8]) -> Option<String> {
    let header_end = find_subslice(raw, b"\r\n\r\n")?;
    let header_text = std::str::from_utf8(&raw[..header_end]).ok()?;
    let raw_body = &raw[header_end + 4..];

    let mut lines = header_text.split("\r\n");
    let status_line = lines.next()?;
    let mut status_parts = status_line.split_whitespace();
    let version = status_parts.next()?;
    if !version.starts_with("HTTP/1.") {
        return None;
    }
    let status_code = status_parts.next()?;
    if status_code != "200" {
        return None;
    }

    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("transfer-encoding")
                && value
                    .split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
            {
                chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse::<usize>().ok();
            }
        }
    }

    let decoded_owned;
    let body_slice: &[u8] = if chunked {
        decoded_owned = decode_chunked(raw_body)?;
        &decoded_owned
    } else if let Some(len) = content_length {
        if raw_body.len() < len {
            return None;
        }
        &raw_body[..len]
    } else {
        raw_body
    };

    let body_str = std::str::from_utf8(body_slice).ok()?.trim();
    if body_str.starts_with('{') && body_str.ends_with('}') {
        Some(body_str.to_owned())
    } else {
        None
    }
}

fn decode_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = find_subslice(data, b"\r\n")?;
        let size_line = std::str::from_utf8(&data[..crlf]).ok()?;
        let size_hex = size_line.split(';').next()?.trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        data = &data[crlf + 2..];
        if size == 0 {
            return Some(out);
        }
        if data.len() < size + 2 || &data[size..size + 2] != b"\r\n" {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..];
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
