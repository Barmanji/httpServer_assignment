use std::time::Duration;
use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

use crate::{
    accept_connection, artifact::ArtifactRoot, bind_listener, handle_connection, http::Status,
};

struct Fixture(PathBuf);

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let sequence = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "artifact-http-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

async fn request(root: Arc<ArtifactRoot>, method: &str) -> Vec<u8> {
    request_with_range(root, method, None).await
}

async fn request_with_range(root: Arc<ArtifactRoot>, method: &str, range: Option<&str>) -> Vec<u8> {
    let headers = range
        .map(|value| format!("Range: {value}\r\n"))
        .unwrap_or_default();
    request_with_headers(root, method, &headers).await
}

async fn request_with_headers(root: Arc<ArtifactRoot>, method: &str, headers: &str) -> Vec<u8> {
    request_with_rate(root, "/update.bin", method, headers, None).await
}

async fn request_with_rate(
    root: Arc<ArtifactRoot>,
    target: &str,
    method: &str,
    headers: &str,
    rate_limit: Option<u64>,
) -> Vec<u8> {
    let listener = bind_listener(0).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (server, _) = accept_connection(&listener).await.unwrap();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(handle_connection(
        server,
        root,
        Duration::from_secs(5),
        Duration::from_secs(5),
        rate_limit,
        Arc::new(crate::metrics::Metrics::new()),
        shutdown_rx,
    ));
    client
        .write_all(
            format!(
                "{method} {target} HTTP/1.1\r\nHost: local\r\n{headers}Connection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    task.await.unwrap().unwrap();
    response
}

// TEST:(Integration): Query strings preserve artifact routing.
#[tokio::test]
async fn query_strings_preserve_get_head_and_range_routing() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let get = request_with_rate(root.clone(), "/update.bin?", "GET", "", None).await;
    assert!(get.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(get.ends_with(b"0123456789"));

    let head = request_with_rate(root.clone(), "/update.bin?one=1&two=2", "HEAD", "", None).await;
    assert!(head.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(head.ends_with(b"\r\n\r\n"));

    let range = request_with_rate(
        root,
        "/update.bin?test=1&empty=",
        "GET",
        "Range: bytes=2-5\r\n",
        None,
    )
    .await;
    assert!(range.starts_with(b"HTTP/1.1 206 Partial Content\r\n"));
    assert!(range.ends_with(b"2345"));
}

// TEST:(Integration): Missing queried artifacts remain not found.
#[tokio::test]
async fn queried_missing_artifact_returns_not_found() {
    let fixture = Fixture::new();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_rate(root, "/missing.bin?test=1", "GET", "", None).await;

    assert!(response.starts_with(b"HTTP/1.1 404 Not Found\r\n"));
}

// TEST:(Integration): Configured rate paces streamed artifact body.
#[tokio::test]
async fn rate_limit_paces_artifact_transfer() {
    let fixture = Fixture::new();
    let contents = vec![b'x'; 1_500];
    fs::write(fixture.0.join("update.bin"), &contents).unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    let started = std::time::Instant::now();

    let response = request_with_rate(root, "/update.bin", "GET", "", Some(1_000)).await;

    assert!(started.elapsed() >= Duration::from_millis(400));
    assert!(response.ends_with(&contents));
}

// TEST:(Integration): Strong ETag identifies the exact artifact bytes.
#[tokio::test]
async fn get_returns_sha256_backed_strong_etag() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "GET").await;

    assert!(String::from_utf8(response).unwrap().contains(
        "ETag: \"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"\r\n"
    ));
}

// TEST:(Integration): Matching validator permits a safe resumed range.
#[tokio::test]
async fn matching_if_range_returns_partial_bytes() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_headers(
        root,
        "GET",
        "Range: bytes=5-\r\nIf-Range: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\n",
    )
    .await;

    assert!(response.starts_with(b"HTTP/1.1 206 Partial Content\r\n"));
    assert!(response.ends_with(b"56789"));
}

// TEST:(Integration): Changed validator restarts with complete new artifact.
#[tokio::test]
async fn changed_if_range_returns_replacement_from_start() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"old version").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    let replacement = fixture.0.join("replacement.bin");
    fs::write(&replacement, b"new version").unwrap();
    fs::rename(replacement, fixture.0.join("update.bin")).unwrap();

    let response = request_with_headers(
        root,
        "GET",
        "Range: bytes=4-\r\nIf-Range: \"sha256-810e0a408c7146f0af24c1a05aa7fc9a34bb16fcda2b0566ff2bba739f28e58e\"\r\n",
    )
    .await;

    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
    let replacement_etag =
        b"ETag: \"sha256-30e4af48343ed4e5b11ac1d072de79d7b02107894975ceda841cce472a63ab33\"\r\n";
    assert!(
        response
            .windows(replacement_etag.len())
            .any(|window| window == replacement_etag)
    );
    assert!(response.ends_with(b"new version"));
}

// TEST:(Integration): Active download keeps its opened artifact version.
#[tokio::test]
async fn replacement_does_not_change_active_download_bytes() {
    let fixture = Fixture::new();
    let old = vec![b'a'; 2_048];
    let new = vec![b'b'; 2_048];
    fs::write(fixture.0.join("update.bin"), &old).unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    let listener = bind_listener(0).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (server, _) = accept_connection(&listener).await.unwrap();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(handle_connection(
        server,
        Arc::clone(&root),
        Duration::from_secs(5),
        Duration::from_secs(5),
        Some(1_024),
        Arc::new(crate::metrics::Metrics::new()),
        shutdown_rx,
    ));
    client
        .write_all(b"GET /update.bin HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();

    let mut header = Vec::new();
    let mut byte = [0; 1];
    while !header.ends_with(b"\r\n\r\n") {
        client.read_exact(&mut byte).await.unwrap();
        header.push(byte[0]);
    }
    let mut first_half = vec![0; 1_024];
    client.read_exact(&mut first_half).await.unwrap();
    fs::write(fixture.0.join("replacement.bin"), &new).unwrap();
    fs::rename(
        fixture.0.join("replacement.bin"),
        fixture.0.join("update.bin"),
    )
    .unwrap();

    let mut last_half = Vec::new();
    timeout(Duration::from_secs(3), client.read_to_end(&mut last_half))
        .await
        .expect("active transfer should finish")
        .unwrap();
    task.await.unwrap().unwrap();
    assert!(header.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert_eq!(first_half, old[..1_024]);
    assert_eq!(last_half, old[1_024..]);

    let current = request(root, "GET").await;
    assert!(current.ends_with(&new));
}

// TEST:(Integration): Matching If-None-Match omits unchanged body.
#[tokio::test]
async fn matching_if_none_match_returns_not_modified() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_headers(
        root,
        "GET",
        "Range: bytes=4-\r\nIf-None-Match: W/\"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"\r\n",
    )
    .await;

    assert!(response.starts_with(b"HTTP/1.1 304 Not Modified\r\n"));
    assert!(response.ends_with(b"\r\n\r\n"));
}

// TEST:(Integration): If-Match requires a current strong validator.
#[tokio::test]
async fn if_match_uses_strong_comparison_and_precedes_cache_conditions() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    let etag = "\"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"";
    let cases = [
        (format!("If-Match: {etag}\r\n"), 200),
        ("If-Match: *\r\n".to_owned(), 200),
        (format!("If-Match: W/{etag}\r\n"), 412),
        ("If-Match: \"other\"\r\n".to_owned(), 412),
        (
            format!("If-Match: \"other\"\r\nIf-None-Match: {etag}\r\n"),
            412,
        ),
    ];

    for (headers, status) in cases {
        let response = request_with_headers(Arc::clone(&root), "GET", &headers).await;
        assert!(
            response.starts_with(format!("HTTP/1.1 {status} ").as_bytes()),
            "unexpected response for {headers:?}"
        );
        if status == 412 {
            assert!(response.ends_with(b"\r\n\r\n"));
        }
    }
}

// TEST:(Integration): Repeated conditional lines retain all validators.
#[tokio::test]
async fn repeated_conditional_fields_are_evaluated_safely() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    let etag = "\"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"";

    let cache = request_with_headers(
        Arc::clone(&root),
        "GET",
        &format!("If-None-Match: \"other\"\r\nIf-None-Match: {etag}\r\n"),
    )
    .await;
    assert!(cache.starts_with(b"HTTP/1.1 304 Not Modified\r\n"));

    let match_response = request_with_headers(
        Arc::clone(&root),
        "GET",
        &format!("If-Match: \"other\"\r\nIf-Match: {etag}\r\n"),
    )
    .await;
    assert!(match_response.starts_with(b"HTTP/1.1 200 OK\r\n"));

    let ambiguous_range = request_with_headers(
        root,
        "GET",
        &format!("Range: bytes=3-\r\nIf-Range: {etag}\r\nIf-Range: \"other\"\r\n"),
    )
    .await;
    assert!(ambiguous_range.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(ambiguous_range.ends_with(b"robot update"));
}

// TEST:(Integration): Successful and failed responses include HTTP dates.
#[tokio::test]
async fn responses_include_valid_http_dates() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());
    for path in ["GET", "HEAD"] {
        let response = request(Arc::clone(&root), path).await;
        let head = String::from_utf8_lossy(
            &response[..response.windows(4).position(|w| w == b"\r\n\r\n").unwrap()],
        );
        let date = head
            .lines()
            .find_map(|line| line.strip_prefix("Date: "))
            .expect("Date header");
        let parsed = httpdate::parse_http_date(date).expect("valid HTTP date");
        assert!(parsed.elapsed().unwrap_or_default() < Duration::from_secs(5));
    }
    let response = request_with_headers(root, "GET", "If-Match: \"other\"\r\n").await;
    let head = String::from_utf8_lossy(&response);
    let date = head
        .lines()
        .find_map(|line| line.strip_prefix("Date: "))
        .expect("Date header on 412");
    assert!(httpdate::parse_http_date(date).is_ok());
}

// TEST:(unit): Expected path failures differ from internal faults.
#[test]
fn artifact_errors_get_appropriate_http_statuses() {
    let cases = [
        (
            std::io::Error::from(std::io::ErrorKind::NotFound),
            Status::NotFound,
        ),
        (
            std::io::Error::from(std::io::ErrorKind::PermissionDenied),
            Status::Forbidden,
        ),
        (
            std::io::Error::from(std::io::ErrorKind::InvalidInput),
            Status::NotFound,
        ),
        (
            std::io::Error::from_raw_os_error(rustix::io::Errno::LOOP.raw_os_error()),
            Status::NotFound,
        ),
        (
            std::io::Error::from_raw_os_error(rustix::io::Errno::IO.raw_os_error()),
            Status::InternalServerError,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(crate::artifact_error_status(&error), expected);
    }
}

// TEST:(Integration): GET returns requested inclusive byte interval.
#[tokio::test]
async fn get_returns_a_closed_byte_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=2-5")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 2-5/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n2345"
    );
}

// TEST:(Integration): Unsatisfiable range reports artifact size.
#[tokio::test]
async fn get_returns_416_for_out_of_bounds_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=10-12")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nContent-Range: bytes */10\r\nConnection: close\r\n\r\n"
    );
}

// TEST:(Integration): Open-ended range returns remaining artifact bytes.
#[tokio::test]
async fn get_returns_open_ended_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=5-")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 5\r\nContent-Range: bytes 5-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n56789"
    );
}

// TEST:(Integration): Suffix range returns final artifact bytes.
#[tokio::test]
async fn get_returns_suffix_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=-3")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 7-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n789"
    );
}

// TEST:(Integration): Empty artifact rejects byte ranges cleanly.
#[tokio::test]
async fn empty_artifact_returns_unsatisfied_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=0-")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nContent-Range: bytes */0\r\nConnection: close\r\n\r\n"
    );
}

// TEST:(Integration): End beyond EOF clamps to final byte.
#[tokio::test]
async fn get_clamps_closed_range_end_to_file_size() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=8-50")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 8-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n89"
    );
}

// TEST:(Integration): Multiple byte ranges stream as multipart content.
#[tokio::test]
async fn get_returns_multipart_ranges() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=0-1,5-7")).await;
    let response_text = String::from_utf8(response.clone()).unwrap();
    let content_type = response_text
        .lines()
        .find(|line| line.starts_with("Content-Type: multipart/byteranges; boundary="))
        .expect("multipart Content-Type should provide a boundary");
    let boundary = content_type.split("boundary=").nth(1).unwrap();
    let body = format!(
        "--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes 0-1/10\r\n\r\n01\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes 5-7/10\r\n\r\n567\r\n--{boundary}--\r\n"
    );
    assert!(response_text.starts_with("HTTP/1.1 206 Partial Content\r\n"));
    assert!(response_text.contains(&format!("Content-Length: {}\r\n", body.len())));
    assert!(response.ends_with(body.as_bytes()));
}

// TEST:(Integration): Partially satisfiable sets preserve valid ranges.
#[tokio::test]
async fn get_ignores_unsatisfiable_member_when_another_matches() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=20-30,2-4")).await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 2-4/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-84d89877f0d4041efb6bf91a16f0248f2fd573e6af05c19f96bedb9f882f7882\"\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n234"
    );
}

// TEST:(Integration): GET returns file bytes and download headers.
#[tokio::test]
async fn get_returns_artifact_bytes_and_headers() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "GET").await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"\r\nRepr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\nConnection: close\r\n\r\nrobot update"
    );
}

// TEST:(Integration): Full representation digest accompanies download.
#[tokio::test]
async fn get_includes_standard_representation_digest() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "GET").await;
    let response_text = String::from_utf8(response).unwrap();

    assert!(
        response_text
            .contains("Repr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\n")
    );
}

// TEST:(Integration): HEAD returns GET metadata without an artifact body.
#[tokio::test]
async fn head_returns_headers_without_body() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "HEAD").await;

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: \"sha256-a30942b15ac095ef2affc86c12615bcc7c4f575cad43f7b036b68fd2d73017b5\"\r\nRepr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\nConnection: close\r\n\r\n"
    );
}
