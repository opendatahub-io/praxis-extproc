//! HTTP contracts through real Envoy and the product executable or service.
//!
//! These use the ExtProc protocol documented in Envoy's
//! `service/ext_proc/v3/external_processor.proto`: an absent body mutation
//! forwards original bytes, whereas an empty mutation suppresses them.

use std::{
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures::StreamExt as _;
use http_body_util::{BodyExt as _, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Frame, Incoming},
    service::service_fn,
};
use praxis_extproc::server::PraxisExtProc;
use praxis_proto::envoy::service::ext_proc::v3::external_processor_server::ExternalProcessorServer;
use tokio::{net::TcpListener, sync::Notify, task::JoinHandle};
use tonic::transport::Channel;

use super::*;

mod rejection;

const DEADLINE: Duration = Duration::from_secs(10);
/// Envoy's `ext_proc` `grpc_service.timeout` and `message_timeout` in `extproc_filter_config`; a request
/// that extproc never picks up is answered with 504 once this fires.
const EXTPROC_TIMEOUT: Duration = Duration::from_secs(10);
/// Time for Envoy to receive extproc's GOAWAY after SIGTERM before the drain test sends its next request.
const GOAWAY_SETTLE: Duration = Duration::from_millis(50);
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
// Serialize allocation through readiness so another world's backend cannot
// claim a port released just before a child process binds it.
static WORLD_STARTUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// The extproc cluster and filter settings from this repo's ODH `EnvoyFilter`
// (deploy/overlays/odh/envoy-filter.yaml), written out so the test keeps the
// deployed values. ai-gateway-controller vendors the same file for MaaS tenants
// (config/manifests/praxis-extproc/overlays/odh). Update these if either changes.

/// HTTP/2 keepalive PING interval.
const PRODUCTION_H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// How long Envoy waits for a PING to be answered before closing the connection.
const PRODUCTION_H2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// HTTP/2 stream limit per extproc connection.
const PRODUCTION_H2_MAX_CONCURRENT_STREAMS: u32 = 8;

/// Idle seconds before the first TCP keepalive probe.
const PRODUCTION_TCP_KEEPALIVE_TIME_SECS: u32 = 120;

/// Seconds between TCP keepalive probes.
const PRODUCTION_TCP_KEEPALIVE_INTERVAL_SECS: u32 = 30;

/// Unanswered TCP keepalive probes before the connection is dropped.
const PRODUCTION_TCP_KEEPALIVE_PROBES: u32 = 3;

/// Both `grpc_service.timeout` and `message_timeout`.
const PRODUCTION_EXTPROC_TIMEOUT: Duration = Duration::from_secs(300);

/// Key of Envoy's upstream HTTP protocol options extension.
const HTTP_PROTOCOL_OPTIONS: &str = "envoy.extensions.upstreams.http.v3.HttpProtocolOptions";

/// Envoy adds up to this much random jitter to the keepalive interval (`interval_jitter` default in
/// `KeepaliveSettings`, `protocol.proto`), so a PING can come this much later than the interval.
const ENVOY_KEEPALIVE_JITTER_PERCENT: u32 = 15;

/// Slack on top of the keepalive cycle, so a PING sent late under the full tier's parallel load still
/// falls inside the idle period.
const KEEPALIVE_MARGIN: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_releases_sse_before_the_backend_is_allowed_to_finish() {
    for input in [false, true] {
        let world = World::new("STREAMED", NemoReply::Pass, false).await;
        let response = world.send((input, false), true).await;
        assert_eq!(response.status(), 200);
        let mut stream = response.bytes_stream();
        let first = tokio::time::timeout(DEADLINE, stream.next())
            .await
            .expect("first token must arrive while backend completion is blocked")
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&first).contains("first"));
        assert_eq!(world.nemo.calls().len(), usize::from(input));
        world.finish.notify_one();
        let mut rest = Vec::new();
        while let Some(chunk) = tokio::time::timeout(DEADLINE, stream.next()).await.unwrap() {
            rest.extend_from_slice(&chunk.unwrap());
        }
        assert!(String::from_utf8_lossy(&rest).contains("[DONE]"));
        world.assert_selection_headers_removed();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_checks_both_phases_in_buffered_and_streamed_configurations() {
    for mode in ["BUFFERED", "STREAMED"] {
        let world = World::new(mode, NemoReply::BlockOutput, false).await;
        let response = world.send((true, true), false).await;
        assert_eq!(response.status(), 200);
        let body = response.text().await.unwrap();
        assert!(body.contains("content_blocked"), "{mode}: {body}");
        assert!(!body.contains("private answer"));
        assert_eq!(
            world.nemo.calls().len(),
            2,
            "Input and Output must both run through the deployed process"
        );
        world.assert_selection_headers_removed();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_never_releases_partial_output_before_the_guardrail_verdict() {
    let world = World::new("STREAMED", NemoReply::BlockOutput, true).await;
    let response = world.send((false, true), false).await;
    let mut stream = response.bytes_stream();
    tokio::time::timeout(DEADLINE, world.first_frame.notified())
        .await
        .expect("backend must yield its first frame before checking for leaks");
    assert!(
        tokio::time::timeout(Duration::from_millis(150), stream.next())
            .await
            .is_err(),
        "partial output must be withheld"
    );
    assert!(
        world.nemo.calls().is_empty(),
        "no verdict may be requested on incomplete JSON"
    );
    world.finish.notify_one();
    let mut output = Vec::new();
    while let Some(chunk) = tokio::time::timeout(DEADLINE, stream.next()).await.unwrap() {
        output.extend_from_slice(&chunk.unwrap());
    }
    let body: serde_json::Value = serde_json::from_slice(&output)
        .expect("the response must be one complete error document without a leaked JSON prefix");
    assert_eq!(body["error"]["code"], "content_blocked");
    assert_eq!(body["error"]["type"], "guardrail_violation");
    assert_eq!(
        body.as_object().unwrap().len(),
        1,
        "only the guardrail error may be sent"
    );
    assert_eq!(world.nemo.calls().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_rejects_output_guarded_sse_before_contacting_the_model() {
    let world = World::new("STREAMED", NemoReply::Pass, false).await;
    let response = world.send((false, true), true).await;
    assert_eq!(response.status(), 422);
    assert!(
        response
            .text()
            .await
            .unwrap()
            .contains("streaming responses are not supported")
    );
    assert!(
        world.requests.lock().unwrap().is_empty(),
        "the model must not be called on rejection"
    );
    assert!(world.nemo.calls().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_preserves_non_streaming_anthropic_translation() {
    let world = World::new("STREAMED", NemoReply::Pass, true).await;
    let url = world.url.replace("/v1/chat/completions", "/v1/messages");
    let response = reqwest::Client::builder()
        .timeout(DEADLINE)
        .no_proxy()
        .build()
        .unwrap()
        .post(url)
        .json(&json!({"model":"test","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    world.finish.notify_one();
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(
        body["type"], "message",
        "translator must still receive the complete JSON: {body}"
    );
    assert_eq!(body["content"][0]["text"], "private answer");
    assert!(world.nemo.calls().is_empty());
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

struct World {
    /// Envoy's admin listener, for `/stats` and `/config_dump`.
    admin_address: SocketAddr,
    /// Request bodies exactly as the backend received them, in arrival order.
    bodies: Arc<Mutex<Vec<Bytes>>>,
    children: Vec<Process>,
    finish: Arc<Notify>,
    first_frame: Arc<Notify>,
    health_address: SocketAddr,
    metrics_address: SocketAddr,
    nemo: Harness,
    requests: Arc<Mutex<Vec<http::HeaderMap>>>,
    task: JoinHandle<()>,
    url: String,
}

impl Drop for World {
    fn drop(&mut self) {
        self.children.clear();
        self.task.abort();
    }
}

impl World {
    async fn new(mode: &str, reply: NemoReply, hold_json: bool) -> Self {
        Self::with_modes("BUFFERED", mode, false, reply, hold_json).await
    }

    async fn with_modes(
        request_mode: &str,
        response_mode: &str,
        no_header_wait: bool,
        reply: NemoReply,
        hold_json: bool,
    ) -> Self {
        Self::configured(
            EnvoyModes::new(request_mode, response_mode, no_header_wait),
            reply,
            hold_json,
            |_| {},
        )
        .await
    }

    async fn configured(
        mut modes: EnvoyModes<'_>,
        reply: NemoReply,
        hold_json: bool,
        configure: impl FnOnce(&mut praxis_extproc::config::ExtProcConfig),
    ) -> Self {
        let _startup = WORLD_STARTUP.lock().await;
        let envoy = std::env::var_os("ENVOY_BIN").expect("set ENVOY_BIN to the Envoy executable; use make test-envoy");
        let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target/envoy-tests")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&directory).unwrap();
        // The translator requires selected-upstream body processing, which is
        // independently restricted to BUFFERED requests. FDS worlds exercise
        // guardrails without that incompatible filter.
        let translation = modes.request == "BUFFERED";
        let nemo = Box::pin(Harness::new(reply, translation)).await;
        let finish = Arc::new(Notify::new());
        let first_frame = Arc::new(Notify::new());
        let record = BackendRecord::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = listener.local_addr().unwrap();
        let task = spawn_backend(
            listener,
            Arc::clone(&finish),
            Arc::clone(&first_frame),
            record.clone(),
            hold_json,
        );
        let reserved_grpc = reserve_address();
        let reserved_frontend = reserve_address();
        let reserved_health = reserve_address();
        let reserved_metrics = reserve_address();
        let reserved_admin = reserve_address();
        let grpc = reserved_grpc.local_addr().unwrap();
        let frontend = reserved_frontend.local_addr().unwrap();
        let health_address = reserved_health.local_addr().unwrap();
        let metrics_address = reserved_metrics.local_addr().unwrap();
        let admin_address = reserved_admin.local_addr().unwrap();
        modes.admin = Some(admin_address);
        let mut cfg = support::configuration(&nemo.endpoint, translation, 2_097_152);
        configure(&mut cfg);
        cfg.server.grpc_address = grpc.to_string();
        cfg.server.health_address = health_address.to_string();
        cfg.server.metrics_address = metrics_address.to_string();
        let config_path = directory.join("extproc.yaml");
        // metrics_auth defaults to enabled and exits when this process has no kubeconfig.
        let config = serde_yaml::to_value(serde_json::json!({
            "filter_chains": cfg.filter_chains,
            "insecure_options": {"allow_private_upstreams": true},
            "server": {
                "grpc_address": cfg.server.grpc_address,
                "health_address": cfg.server.health_address,
                "metrics_address": cfg.server.metrics_address,
                "max_body_bytes": cfg.server.max_body_bytes.get(),
                "metrics_auth": {"enabled": false},
            }
        }))
        .unwrap();
        std::fs::write(&config_path, serde_yaml::to_string(&config).unwrap()).unwrap();
        let extproc_log = std::fs::File::create(directory.join("extproc.log")).unwrap();
        drop((reserved_grpc, reserved_health, reserved_metrics));
        let mut extproc_command = Command::new(env!("CARGO_BIN_EXE_praxis-extproc"));
        extproc_command
            .arg("-c")
            .arg(&config_path)
            .stdout(Stdio::from(extproc_log.try_clone().unwrap()))
            .stderr(Stdio::from(extproc_log));
        // Set on the child only: changing this process's environment would leak
        // into tests running in parallel.
        if let Some(limit) = modes.grpc_max_recv {
            extproc_command.env(
                praxis_extproc::grpc_limits::GRPC_MAX_RECV_MSG_SIZE_ENV,
                limit.to_string(),
            );
        }
        let extproc = Process(extproc_command.spawn().unwrap());
        let envoy_path = directory.join("envoy.json");
        std::fs::write(&envoy_path, envoy_config(modes, frontend, grpc, backend).to_string()).unwrap();
        let envoy_log = std::fs::File::create(directory.join("envoy.log")).unwrap();
        drop((reserved_frontend, reserved_admin));
        let proxy = Process(
            Command::new(envoy)
                .args(["--concurrency", "1", "--disable-hot-restart", "-c"])
                .arg(&envoy_path)
                .stdout(Stdio::from(envoy_log.try_clone().unwrap()))
                .stderr(Stdio::from(envoy_log))
                .spawn()
                .unwrap(),
        );
        let mut world = Self {
            admin_address,
            bodies: record.bodies,
            children: vec![extproc, proxy],
            finish,
            first_frame,
            health_address,
            metrics_address,
            nemo,
            requests: record.requests,
            task,
            url: format!("http://{frontend}/v1/chat/completions"),
        };
        for address in [grpc, frontend, admin_address] {
            tokio::time::timeout(DEADLINE, async {
                loop {
                    for child in &mut world.children {
                        assert!(
                            child.0.try_wait().unwrap().is_none(),
                            "child exited before readiness; logs: {}",
                            directory.display()
                        );
                    }
                    if tokio::net::TcpStream::connect(address).await.is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|error| panic!("listener {address} failed: {error}; logs: {}", directory.display()));
        }
        world
    }

    async fn send(&self, selected: (bool, bool), stream: bool) -> reqwest::Response {
        self.request(selected, stream).send().await.unwrap()
    }

    fn request(&self, selected: (bool, bool), stream: bool) -> reqwest::RequestBuilder {
        self.request_within(selected, stream, DEADLINE)
    }

    fn request_within(&self, selected: (bool, bool), stream: bool, timeout: Duration) -> reqwest::RequestBuilder {
        reqwest::Client::builder()
            .timeout(timeout)
            .no_proxy()
            .build()
            .unwrap()
            .post(&self.url)
            .header("x-aigateway-guardrail-input", if selected.0 { "true" } else { "false" })
            .header(
                "x-aigateway-guardrail-output",
                if selected.1 { "true" } else { "false" },
            )
            .json(&json!({"model":"test","messages":[{"role":"user","content":"hello"}],"stream":stream}))
    }

    #[cfg(unix)]
    fn terminate_extproc(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.children[0].0.id().to_string()])
            .status()
            .expect("signal ext-proc");
        assert!(status.success(), "SIGTERM must reach ext-proc");
    }

    /// Waits until the health sidecar reports ExtProc as `NotServing`, the signal
    /// readiness probes read when the graceful drain begins.
    async fn wait_not_serving(&self) {
        let service = <ExternalProcessorServer<PraxisExtProc> as tonic::server::NamedService>::NAME.to_owned();
        let not_serving = i32::from(tonic_health::pb::health_check_response::ServingStatus::NotServing);
        tokio::time::timeout(DEADLINE, async {
            loop {
                if let Ok(channel) = Channel::from_shared(format!("http://{}", self.health_address))
                    .expect("valid health uri")
                    .connect()
                    .await
                {
                    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
                    if let Ok(response) = client
                        .check(tonic_health::pb::HealthCheckRequest {
                            service: service.clone(),
                        })
                        .await
                        && response.into_inner().status == not_serving
                    {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ext-proc must report NotServing once draining");
    }

    async fn wait_extproc_exit(&mut self, within: Duration) -> std::process::ExitStatus {
        tokio::time::timeout(within, async {
            loop {
                if let Some(status) = self.children[0].0.try_wait().expect("poll ext-proc exit") {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ext-proc must exit after the drain")
    }

    fn assert_selection_headers_removed(&self) {
        let requests = self.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        assert!(!requests[0].contains_key("x-aigateway-guardrail-input"));
        assert!(!requests[0].contains_key("x-aigateway-guardrail-output"));
    }

    /// Current `praxis_extproc_body_size_rejections_total` from extproc's
    /// metrics endpoint. Absent from the page until first incremented, so
    /// a missing line reads as zero.
    async fn body_size_rejections(&self) -> u64 {
        let page = reqwest::Client::builder()
            .timeout(DEADLINE)
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("http://{}/metrics", self.metrics_address))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        page.lines()
            .find_map(|line| line.strip_prefix("praxis_extproc_body_size_rejections_total "))
            .map_or(0, |value| value.trim().parse().unwrap())
    }

    /// GET a path from Envoy's admin listener.
    async fn envoy_admin(&self, path: &str) -> String {
        reqwest::Client::builder()
            .timeout(DEADLINE)
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("http://{}{path}", self.admin_address))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    }

    /// One Envoy counter. A missing stat fails rather than reading as zero,
    /// so a misspelled name cannot pass a "nothing happened" assertion.
    async fn envoy_stat(&self, name: &str) -> u64 {
        let prefix = format!("{name}: ");
        self.envoy_admin("/stats")
            .await
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("Envoy reports no stat {name}"))
            .trim()
            .parse()
            .unwrap()
    }

    /// Envoy still uses its first extproc connection, has closed none, and
    /// every keepalive PING was acknowledged, as RFC 9113 section 6.7 requires.
    async fn assert_extproc_connection_survived(&self, context: &str) {
        assert_eq!(
            self.envoy_stat("cluster.extproc.upstream_cx_total").await,
            1,
            "{context}: Envoy must keep its first extproc connection, not open another"
        );
        assert_eq!(
            self.envoy_stat("cluster.extproc.upstream_cx_destroy").await,
            0,
            "{context}: the extproc connection must not be closed"
        );
        assert_eq!(
            self.envoy_stat("cluster.extproc.http2.keepalive_timeout").await,
            0,
            "{context}: extproc must answer every keepalive PING"
        );
    }

    /// Guards against a vacuous pass: without keepalive on the extproc
    /// cluster Envoy sends no PINGs, and the survival checks prove nothing.
    async fn assert_production_keepalive_loaded(&self) {
        let dump: serde_json::Value =
            serde_json::from_str(&self.envoy_admin("/config_dump?resource=static_clusters").await).unwrap();
        let cluster = dump["configs"]
            .as_array()
            .expect("config_dump lists the static clusters")
            .iter()
            .map(|entry| &entry["cluster"])
            .find(|cluster| cluster["name"] == "extproc")
            .expect("config_dump contains the extproc cluster");
        let protocol_options = &cluster["typed_extension_protocol_options"][HTTP_PROTOCOL_OPTIONS];
        let keepalive = &protocol_options["explicit_http_config"]["http2_protocol_options"]["connection_keepalive"];
        assert_eq!(
            keepalive["interval"],
            envoy_duration(PRODUCTION_H2_KEEPALIVE_INTERVAL),
            "Envoy must run the extproc cluster with production's keepalive: {cluster}"
        );
        assert_eq!(
            keepalive["timeout"],
            envoy_duration(PRODUCTION_H2_KEEPALIVE_TIMEOUT),
            "Envoy must run the extproc cluster with production's keepalive: {cluster}"
        );
    }

    /// POST a chat-completions body padded with trailing whitespace to
    /// `body_len` bytes, selecting the input guardrail when `guard_input` is
    /// set. Trailing spaces keep the document valid JSON, so the guardrail
    /// extracts the same prompt no matter how large the body is. Returns the
    /// HTTP status.
    async fn send_padded_body(&self, body_len: usize, guard_input: bool) -> reqwest::StatusCode {
        let mut body =
            serde_json::to_vec(&json!({"model":"test","messages":[{"role":"user","content":"hello"}]})).unwrap();
        body.resize(body_len, b' ');
        self.post_body(body, guard_input).await
    }

    /// POST `body` unchanged as a JSON request, selecting the input guardrail
    /// when `guard_input` is set. Returns the HTTP status.
    async fn post_body(&self, body: Vec<u8>, guard_input: bool) -> reqwest::StatusCode {
        let mut request = reqwest::Client::builder()
            .timeout(DEADLINE)
            .no_proxy()
            .build()
            .unwrap()
            .post(&self.url)
            .header("content-type", "application/json")
            .body(body);
        if guard_input {
            request = request.header("x-aigateway-guardrail-input", "true");
        }
        request.send().await.unwrap().status()
    }
}

fn reserve_address() -> std::net::TcpListener {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap()
}

/// What the fake backend records about every request it receives. Clones
/// share the same lists.
#[derive(Clone, Default)]
struct BackendRecord {
    /// Request headers, in arrival order.
    requests: Arc<Mutex<Vec<http::HeaderMap>>>,
    /// Request bodies exactly as received, in arrival order.
    bodies: Arc<Mutex<Vec<Bytes>>>,
}

fn spawn_backend(
    listener: TcpListener,
    finish: Arc<Notify>,
    first_frame: Arc<Notify>,
    record: BackendRecord,
    hold_json: bool,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        while let Ok((socket, _)) = listener.accept().await {
            let finish = Arc::clone(&finish);
            let first_frame = Arc::clone(&first_frame);
            let record = record.clone();
            connections.spawn(async move {
                let service = service_fn(move |request| {
                    backend_response(
                        request,
                        Arc::clone(&finish),
                        Arc::clone(&first_frame),
                        record.clone(),
                        hold_json,
                    )
                });
                drop(
                    hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                        .await,
                );
            });
        }
    })
}

async fn backend_response(
    request: Request<Incoming>,
    finish: Arc<Notify>,
    first_frame: Arc<Notify>,
    record: BackendRecord,
    hold_json: bool,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    record.requests.lock().unwrap().push(request.headers().clone());
    let body = request.into_body().collect().await.unwrap().to_bytes();
    record.bodies.lock().unwrap().push(body.clone());
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let streaming = value["stream"] == true;
    let json = serde_json::to_vec(&json!({
        "id":"chatcmpl-test", "object":"chat.completion", "created":1, "model":"test",
        "choices":[{"index":0,"message":{"role":"assistant","content":"private answer"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}
    }))
    .unwrap();
    let body = if streaming || hold_json {
        let (first, last) = if streaming {
            (
                Bytes::from_static(b"data: first\n\n"),
                Bytes::from_static(b"data: [DONE]\n\n"),
            )
        } else {
            let split = json.len() / 2;
            (
                Bytes::copy_from_slice(&json[..split]),
                Bytes::copy_from_slice(&json[split..]),
            )
        };
        let chunks = futures::stream::unfold(
            (0, first, last, finish, first_frame),
            |(step, first, last, finish, first_frame)| async move {
                let chunk = match step {
                    0 => first.clone(),
                    1 => {
                        first_frame.notify_one();
                        finish.notified().await;
                        last.clone()
                    },
                    _ => return None,
                };
                Some((
                    Ok::<_, Infallible>(Frame::data(chunk)),
                    (step + 1, first, last, finish, first_frame),
                ))
            },
        );
        StreamBody::new(chunks).boxed_unsync()
    } else {
        Full::new(Bytes::from(json)).boxed_unsync()
    };
    Ok(Response::builder()
        .header(
            "content-type",
            if streaming {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .body(body)
        .unwrap())
}

#[derive(Clone, Copy)]
struct EnvoyModes<'a> {
    /// Envoy's admin listener, for `/stats` and `/config_dump`; `None` runs
    /// Envoy without one.
    admin: Option<SocketAddr>,
    /// Envoy's listener `per_connection_buffer_limit_bytes`; `None` keeps
    /// Envoy's default.
    buffer_limit: Option<u32>,
    /// extproc's (not Envoy's) gRPC receive limit, set as `GRPC_MAX_RECV_MSG_SIZE`
    /// on the extproc process; `None` keeps the binary's default.
    grpc_max_recv: Option<usize>,
    no_header_wait: bool,
    /// Give the extproc cluster production's connection settings (HTTP/2
    /// keepalive, stream limit, TCP keepalive) and production's `ext_proc`
    /// timeouts; `false` keeps the bare test cluster.
    production_extproc_connection: bool,
    request: &'a str,
    request_trailers: &'a str,
    response: &'a str,
}

impl<'a> EnvoyModes<'a> {
    fn new(request: &'a str, response: &'a str, no_header_wait: bool) -> Self {
        Self {
            admin: None,
            buffer_limit: None,
            grpc_max_recv: None,
            no_header_wait,
            production_extproc_connection: false,
            request,
            request_trailers: "SEND",
            response,
        }
    }
}

fn extproc_filter_config(modes: EnvoyModes<'_>) -> serde_json::Value {
    let timeout = envoy_duration(if modes.production_extproc_connection {
        PRODUCTION_EXTPROC_TIMEOUT
    } else {
        EXTPROC_TIMEOUT
    });
    json!({
        "@type": "type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor",
        "grpc_service": {"envoy_grpc": {"cluster_name": "extproc"}, "timeout": timeout},
        "failure_mode_allow": false,
        "allow_mode_override": true,
        "message_timeout": timeout,
        "send_body_without_waiting_for_header_response": modes.no_header_wait,
        "processing_mode": {
            "request_header_mode": "SEND",
            "response_header_mode": "SEND",
            "request_body_mode": modes.request,
            "response_body_mode": modes.response,
            "request_trailer_mode": modes.request_trailers,
            "response_trailer_mode": "SEND"
        }
    })
}

fn envoy_config(
    modes: EnvoyModes<'_>,
    frontend: SocketAddr,
    grpc: SocketAddr,
    backend: SocketAddr,
) -> serde_json::Value {
    let address = |port| json!({"socket_address":{"address":"127.0.0.1","port_value":port}});
    let cluster = |name: &str, endpoint: SocketAddr| json!({"name":name,"type":"STATIC","connect_timeout":"2s","load_assignment":{"cluster_name":name,"endpoints":[{"lb_endpoints":[{"endpoint":{"address":address(endpoint.port())}}]}]}});
    let mut processor = cluster("extproc", grpc);
    if modes.production_extproc_connection {
        processor["typed_extension_protocol_options"] = production_extproc_protocol_options();
        processor["upstream_connection_options"] = json!({"tcp_keepalive": {
            "keepalive_time": PRODUCTION_TCP_KEEPALIVE_TIME_SECS,
            "keepalive_interval": PRODUCTION_TCP_KEEPALIVE_INTERVAL_SECS,
            "keepalive_probes": PRODUCTION_TCP_KEEPALIVE_PROBES,
        }});
    } else {
        processor["http2_protocol_options"] = json!({});
    }
    let mut config = json!({"static_resources":{
        "listeners":[{"name":"http","address":address(frontend.port()),"filter_chains":[{"filters":[{"name":"envoy.filters.network.http_connection_manager","typed_config":{
            "@type":"type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager","stat_prefix":"test","http_protocol_options":{"enable_trailers":true},"route_config":{"name":"test","virtual_hosts":[{"name":"all","domains":["*"],"routes":[{"match":{"prefix":"/"},"route":{"cluster":"backend","timeout":"0s"}}]}]},
            "http_filters":[{"name":"envoy.filters.http.ext_proc","typed_config":extproc_filter_config(modes)},{"name":"envoy.filters.http.router","typed_config":{"@type":"type.googleapis.com/envoy.extensions.filters.http.router.v3.Router"}}]
        }}]}]}],"clusters":[processor,cluster("backend", backend)]}});
    if let Some(limit) = modes.buffer_limit {
        config["static_resources"]["listeners"][0]["per_connection_buffer_limit_bytes"] = json!(limit);
    }
    if let Some(admin) = modes.admin {
        config["admin"] = json!({"address": address(admin.port())});
    }
    config
}

/// A duration in Envoy's JSON form, e.g. `5s` or `0.5s`.
fn envoy_duration(duration: Duration) -> String {
    format!("{}s", duration.as_secs_f64())
}

/// The extproc cluster's `typed_extension_protocol_options` as production sets them.
fn production_extproc_protocol_options() -> serde_json::Value {
    let mut options = json!({});
    options[HTTP_PROTOCOL_OPTIONS] = json!({
        "@type": format!("type.googleapis.com/{HTTP_PROTOCOL_OPTIONS}"),
        "explicit_http_config": {"http2_protocol_options": {
            "connection_keepalive": {
                "interval": envoy_duration(PRODUCTION_H2_KEEPALIVE_INTERVAL),
                "timeout": envoy_duration(PRODUCTION_H2_KEEPALIVE_TIMEOUT),
            },
            "max_concurrent_streams": PRODUCTION_H2_MAX_CONCURRENT_STREAMS,
        }},
    });
    options
}

/// Production connection settings on the extproc cluster, production request mode. Production response modes
/// are those ai-gateway-controller allows: `STREAMED` (default), `BUFFERED` (output guardrails) and `NONE`.
fn production_connection_modes(response_mode: &str) -> EnvoyModes<'_> {
    let mut modes = EnvoyModes::new("BUFFERED", response_mode, false);
    modes.production_extproc_connection = true;
    modes
}

/// Long enough for keepalive PINGs to be sent and their answers awaited.
/// Derived from the production values so it follows them if they change.
fn keepalive_window() -> Duration {
    PRODUCTION_H2_KEEPALIVE_INTERVAL * (100 + ENVOY_KEEPALIVE_JITTER_PERCENT) / 100
        + PRODUCTION_H2_KEEPALIVE_TIMEOUT
        + KEEPALIVE_MARGIN
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_fds_withholds_all_output_until_the_complete_guardrail_verdict() {
    for no_header_wait in [false, true] {
        for reply in [NemoReply::BlockOutput, NemoReply::Unavailable, NemoReply::Timeout] {
            let world = World::with_modes(
                "FULL_DUPLEX_STREAMED",
                "FULL_DUPLEX_STREAMED",
                no_header_wait,
                reply,
                true,
            )
            .await;
            let request = world.request((false, true), false);
            let (first_bytes, mut bytes_seen) = tokio::sync::mpsc::channel(1);
            let client = tokio::spawn(async move {
                let response = request.send().await.unwrap();
                let status = response.status();
                let mut stream = response.bytes_stream();
                let mut output = Vec::new();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.unwrap();
                    if !chunk.is_empty() {
                        let _sent = first_bytes.try_send(());
                        output.extend_from_slice(&chunk);
                    }
                }
                (status, output)
            });
            tokio::time::timeout(DEADLINE, world.first_frame.notified())
                .await
                .expect("backend must emit its first frame before checking privacy");
            assert!(
                tokio::time::timeout(Duration::from_millis(150), bytes_seen.recv())
                    .await
                    .is_err(),
                "FDS must release no client bytes before the complete verdict"
            );
            assert!(
                world.nemo.calls().is_empty(),
                "FDS must not submit a partial document to NeMo"
            );
            world.finish.notify_one();
            let (status, output) = tokio::time::timeout(DEADLINE, client)
                .await
                .expect("replacement must terminate at EOS")
                .unwrap();
            assert_eq!(status, 200);
            let body: serde_json::Value =
                serde_json::from_slice(&output).expect("one complete replacement document with no leaked prefix");
            let code = if matches!(reply, NemoReply::BlockOutput) {
                "content_blocked"
            } else {
                "evaluation_failed"
            };
            assert_eq!(body["error"]["code"], code, "no_header_wait={no_header_wait}");
            assert_eq!(body.as_object().unwrap().len(), 1);
            assert!(!String::from_utf8_lossy(&output).contains("private answer"));
            let calls = world.nemo.calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["guardrails"]["rail_types"][0], "output");
            assert_eq!(calls[0]["messages"][0]["content"], "private answer");
            world.assert_selection_headers_removed();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_fds_input_verdict_controls_backend_dispatch() {
    for no_header_wait in [false, true] {
        for reply in [
            NemoReply::Pass,
            NemoReply::BlockInput,
            NemoReply::Unavailable,
            NemoReply::Timeout,
        ] {
            let world = World::with_modes(
                "FULL_DUPLEX_STREAMED",
                "FULL_DUPLEX_STREAMED",
                no_header_wait,
                reply,
                false,
            )
            .await;
            let response = world.send((true, false), false).await;
            let expected = match reply {
                NemoReply::Pass => 200,
                NemoReply::BlockInput => 403,
                _ => 500,
            };
            assert_eq!(
                response.status(),
                expected,
                "{reply:?}, no_header_wait={no_header_wait}"
            );
            let body = response.text().await.unwrap();
            if matches!(reply, NemoReply::Pass) {
                assert!(body.contains("private answer"));
                world.assert_selection_headers_removed();
            } else {
                assert!(
                    world.requests.lock().unwrap().is_empty(),
                    "a rejected prompt must never reach the model"
                );
                assert!(!body.contains("private answer"));
            }
            let calls = world.nemo.calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["guardrails"]["rail_types"][0], "input");
            assert_eq!(calls[0]["messages"][0]["content"], "hello");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_rejects_unchecked_request_modes_before_backend_dispatch() {
    for request_mode in ["NONE", "STREAMED"] {
        for no_header_wait in [false, true] {
            let world = World::with_modes(
                request_mode,
                "FULL_DUPLEX_STREAMED",
                no_header_wait,
                NemoReply::Pass,
                false,
            )
            .await;
            let response = world.send((false, true), false).await;
            assert_eq!(response.status(), 500);
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("require BUFFERED or FULL_DUPLEX_STREAMED request bodies")
            );
            assert!(world.requests.lock().unwrap().is_empty());
            assert!(world.nemo.calls().is_empty());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_fds_releases_sse_before_backend_completion() {
    for no_header_wait in [false, true] {
        for input in [false, true] {
            let world = World::with_modes(
                "FULL_DUPLEX_STREAMED",
                "FULL_DUPLEX_STREAMED",
                no_header_wait,
                NemoReply::Pass,
                false,
            )
            .await;
            let response = world.send((input, false), true).await;
            assert_eq!(response.status(), 200);
            let mut stream = response.bytes_stream();
            let first = tokio::time::timeout(DEADLINE, stream.next())
                .await
                .expect("FDS first token must arrive while backend completion is blocked")
                .unwrap()
                .unwrap();
            assert!(String::from_utf8_lossy(&first).contains("first"));
            assert_eq!(world.nemo.calls().len(), usize::from(input));
            world.finish.notify_one();
            let mut rest = Vec::new();
            while let Some(chunk) = tokio::time::timeout(DEADLINE, stream.next()).await.unwrap() {
                rest.extend_from_slice(&chunk.unwrap());
            }
            assert!(String::from_utf8_lossy(&rest).contains("[DONE]"));
            world.assert_selection_headers_removed();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_checks_buffered_requests_with_skipped_http_trailers() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    for response_mode in ["BUFFERED", "STREAMED", "FULL_DUPLEX_STREAMED"] {
        let mut modes = EnvoyModes::new("BUFFERED", response_mode, false);
        modes.request_trailers = "SKIP";
        let world = World::configured(modes, NemoReply::Pass, false, |_| {}).await;
        let uri: http::Uri = world.url.parse().unwrap();
        let mut socket = tokio::net::TcpStream::connect(uri.authority().unwrap().as_str())
            .await
            .unwrap();
        let body = json!({"model":"test","messages":[{"role":"user","content":"trailer prompt"}]}).to_string();
        let message = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nTrailer: x-test-trailer\r\nConnection: close\r\nx-aigateway-guardrail-input: true\r\nx-aigateway-guardrail-output: true\r\n\r\n{:x}\r\n{}\r\n0\r\nx-test-trailer: finished\r\n\r\n",
            uri.path(),
            uri.authority().unwrap(),
            body.len(),
            body,
        );
        socket.write_all(message.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(DEADLINE, socket.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8(bytes).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response_mode}: {response}");
        assert!(response.contains("private answer"), "{response}");
        let calls = world.nemo.calls();
        assert_eq!(calls.len(), 2, "input and output must each run once");
        assert_eq!(calls[0]["messages"][0]["content"], "trailer prompt");
        assert_eq!(calls[1]["messages"][0]["content"], "private answer");
        assert_eq!(world.requests.lock().unwrap().len(), 1);
        world.assert_selection_headers_removed();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_preserves_appended_request_headers_and_response_cookies() {
    for request_mode in ["BUFFERED", "FULL_DUPLEX_STREAMED"] {
        for response_mode in ["BUFFERED", "STREAMED", "FULL_DUPLEX_STREAMED"] {
            let world = World::configured(EnvoyModes::new(request_mode, response_mode, false), NemoReply::Pass, false, |cfg| {
            cfg.filter_chains[0].filters.push(serde_yaml::from_str(
                "filter: headers\nrequest_add:\n  - {name: x-values, value: first}\n  - {name: x-values, value: second}\nresponse_add:\n  - {name: set-cookie, value: session=first}\n  - {name: set-cookie, value: theme=second}\n"
            ).unwrap());
        }).await;
            let response = world.send((false, false), false).await;
            assert_eq!(response.status(), 200);
            let cookies: Vec<_> = response
                .headers()
                .get_all("set-cookie")
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect();
            assert_eq!(
                cookies,
                ["session=first", "theme=second"],
                "{response_mode}: Envoy must append both cookies"
            );
            assert!(response.text().await.unwrap().contains("private answer"));
            let requests = world.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let values: Vec<_> = requests[0]
                .get_all("x-values")
                .iter()
                .flat_map(|value| value.to_str().unwrap().split(',').map(str::trim))
                .collect();
            assert_eq!(values, ["first", "second"], "request additions must append on the wire");
            drop(requests);
            assert!(world.nemo.calls().is_empty());
        }
    }
}

/// extproc must enforce its configured `max_body_bytes` on the unguarded
/// route, through real Envoy, in both delivery modes. A body at or below the
/// limit reaches the backend; one byte over is rejected with 413, counted on
/// `praxis_extproc_body_size_rejections_total`, and never reaches the backend;
/// and extproc keeps serving afterwards.
///
/// BUFFERED runs with Envoy's listener buffer raised above the body; under
/// `FULL_DUPLEX_STREAMED` Envoy does not buffer the whole body, so its default
/// is left in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extproc_enforces_the_server_body_limit_through_envoy() {
    const MIB: usize = 1024 * 1024;
    for (mode, envoy_buffer) in [("BUFFERED", Some(64 * 1024 * 1024)), ("FULL_DUPLEX_STREAMED", None)] {
        for limit in [10 * MIB, 32 * MIB] {
            let mut modes = EnvoyModes::new(mode, mode, false);
            modes.buffer_limit = envoy_buffer;
            let world = World::configured(modes, NemoReply::Pass, false, |cfg| {
                cfg.server.max_body_bytes = praxis_extproc::config::MaxBodyBytes::try_from(limit).unwrap();
            })
            .await;
            let context = format!("{mode}, {} MiB limit", limit / MIB);

            for body_len in [limit - 1, limit] {
                let before = world.body_size_rejections().await;
                assert_eq!(
                    world.send_padded_body(body_len, false).await,
                    200,
                    "{context}: {body_len} bytes must pass"
                );
                assert_eq!(
                    world.body_size_rejections().await,
                    before,
                    "{context}: a within-limit body must not be counted"
                );
            }
            assert_eq!(
                world.requests.lock().unwrap().len(),
                2,
                "{context}: both accepted bodies must reach the backend"
            );
            assert!(
                world.nemo.calls().is_empty(),
                "{context}: the unguarded route must not call the model"
            );

            let before = world.body_size_rejections().await;
            assert_eq!(
                world.send_padded_body(limit + 1, false).await,
                413,
                "{context}: one byte over must be rejected"
            );
            assert_eq!(
                world.body_size_rejections().await,
                before + 1,
                "{context}: the oversized body must be counted"
            );
            assert_eq!(
                world.requests.lock().unwrap().len(),
                2,
                "{context}: a rejected body must not reach the backend"
            );

            // extproc must keep serving after a rejection.
            assert_eq!(
                world.send_padded_body(4096, false).await,
                200,
                "{context}: a small request must succeed after a 413"
            );
            assert_eq!(
                world.requests.lock().unwrap().len(),
                3,
                "{context}: the recovery body must reach the backend"
            );
        }
    }
}

/// With only the input guardrail in the chain, extproc must enforce the
/// guarded 1 MiB input cap through real Envoy in both delivery modes: a body
/// within the cap is evaluated by the provider and forwarded; one byte over is
/// rejected with 413, counted, and never reaches the provider or the backend.
///
/// The guarded cap is the input guardrail's own 1 MiB stream buffer, well
/// below the server's `max_body_bytes`, so a 413 at 1 MiB + 1 proves the
/// guardrail cap and not the server limit.
///
/// The output guardrail is removed deliberately: with both guardrails in the
/// chain, the effective limit is the server's `max_body_bytes`, not 1 MiB.
/// `extproc_applies_the_server_cap_when_an_output_guardrail_is_in_the_chain`
/// covers that case.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extproc_enforces_the_guarded_input_cap_through_envoy() {
    const GUARD_LIMIT: usize = 1024 * 1024;
    for mode in ["BUFFERED", "FULL_DUPLEX_STREAMED"] {
        let mut modes = EnvoyModes::new(mode, mode, false);
        // Raise Envoy's listener buffer above the body so BUFFERED reaches
        // extproc; the server limit stays at the 2 MiB test default so the
        // 1 MiB guardrail buffer is the only cap below the body.
        modes.buffer_limit = Some(64 * 1024 * 1024);
        let world = World::configured(modes, NemoReply::Pass, false, |cfg| {
            cfg.filter_chains[0].filters.retain(|entry| {
                !(entry.filter_type == "ai_guardrails" && entry.config["phase"]["response"].as_bool() == Some(true))
            });
        })
        .await;

        for body_len in [GUARD_LIMIT - 1, GUARD_LIMIT] {
            let before = world.body_size_rejections().await;
            assert_eq!(
                world.send_padded_body(body_len, true).await,
                200,
                "{mode}: {body_len} bytes within the cap must pass"
            );
            assert_eq!(
                world.body_size_rejections().await,
                before,
                "{mode}: a within-cap body must not be counted"
            );
        }
        assert_eq!(
            world.nemo.calls().len(),
            2,
            "{mode}: each accepted body must be evaluated once"
        );
        assert_eq!(
            world.requests.lock().unwrap().len(),
            2,
            "{mode}: each accepted body must reach the backend"
        );

        let before = world.body_size_rejections().await;
        assert_eq!(
            world.send_padded_body(GUARD_LIMIT + 1, true).await,
            413,
            "{mode}: one byte over the cap must be rejected"
        );
        assert_eq!(
            world.body_size_rejections().await,
            before + 1,
            "{mode}: the oversized body must be counted"
        );
        assert_eq!(
            world.nemo.calls().len(),
            2,
            "{mode}: an oversized body must not be evaluated"
        );
        assert_eq!(
            world.requests.lock().unwrap().len(),
            2,
            "{mode}: an oversized body must not reach the backend"
        );
    }
}

/// With both the input and the output guardrail in the chain and only the
/// input check selected, the effective request limit is the server cap, not
/// the input guardrail's 1 MiB, through real Envoy in both delivery modes.
///
/// The chain's request buffer is the largest any filter declares, and the
/// output guardrail declares 64 MiB whether or not its check is selected. The
/// server's `max_body_bytes` (explicitly 2 MiB here) caps that, so bodies up to
/// 2 MiB are accepted and 2 MiB + 1 byte is rejected with 413. Accepted bodies
/// reach `NeMo` and the backend; the rejected one reaches neither and is
/// counted on `praxis_extproc_body_size_rejections_total`.
///
/// Alongside `extproc_enforces_the_guarded_input_cap_through_envoy`, this
/// documents how chain composition changes the effective limit and proves the
/// configured server cap still holds. It pins current behaviour: whether a
/// guarded route should keep a 1 MiB input cap regardless of an output
/// guardrail is pending the testing-plan author.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extproc_applies_the_server_cap_when_an_output_guardrail_is_in_the_chain() {
    const MIB: usize = 1024 * 1024;
    const SERVER_CAP: usize = 2 * MIB;
    for mode in ["BUFFERED", "FULL_DUPLEX_STREAMED"] {
        let mut modes = EnvoyModes::new(mode, mode, false);
        // Raise Envoy's listener buffer above the body so BUFFERED reaches
        // extproc. Both guardrails stay in the chain; only the input check is
        // selected by `send_padded_body(.., true)`.
        modes.buffer_limit = Some(64 * 1024 * 1024);
        let world = World::configured(modes, NemoReply::Pass, false, |cfg| {
            cfg.server.max_body_bytes = praxis_extproc::config::MaxBodyBytes::try_from(SERVER_CAP).unwrap();
        })
        .await;

        for (body_len, expected) in [(MIB, 200), (MIB + 1, 200), (SERVER_CAP, 200), (SERVER_CAP + 1, 413)] {
            let accepted = expected == 200;
            let nemo_before = world.nemo.calls().len();
            let backend_before = world.requests.lock().unwrap().len();
            let rejections_before = world.body_size_rejections().await;

            assert_eq!(
                world.send_padded_body(body_len, true).await,
                expected,
                "{mode}: {body_len} bytes"
            );
            assert_eq!(
                world.nemo.calls().len(),
                nemo_before + usize::from(accepted),
                "{mode}: {body_len} bytes: an accepted body must reach NeMo once, a rejected one never"
            );
            assert_eq!(
                world.requests.lock().unwrap().len(),
                backend_before + usize::from(accepted),
                "{mode}: {body_len} bytes: only an accepted body may reach the backend"
            );
            assert_eq!(
                world.body_size_rejections().await,
                rejections_before + u64::from(!accepted),
                "{mode}: {body_len} bytes: only the rejected body may be counted"
            );
        }
    }
}

/// ai-gateway-controller's default `max_body_bytes`.
const PRODUCTION_MAX_BODY: usize = 10 * 1024 * 1024;

/// Envoy listener buffer as models-as-a-service deploys it.
const PRODUCTION_ENVOY_BUFFER: u32 = 64 * 1024 * 1024;

/// ai-gateway-controller's `grpcRecvFramingHeadroomBytes`, written out so the
/// test keeps the deployed value if extproc's own constant changes.
const PRODUCTION_GRPC_RECV_HEADROOM: usize = 1024 * 1024;

/// `NeMo` timeout from ai-gateway-controller's examples; the harness's 500 ms
/// is too short for a 1 MiB prompt under load.
const PRODUCTION_NEMO_TIMEOUT_MS: u64 = 5000;

/// Multibyte UTF-8 and JSON escapes, so damaged chunks change the bytes.
const INTEGRITY_SEED: &str = "café ☕ quote\"slash\\newline\n";

/// Production request-body settings: response `NONE`, 64 MiB Envoy buffer,
/// gRPC receive limit = body limit + headroom.
fn production_modes(request_mode: &str) -> EnvoyModes<'_> {
    let mut modes = EnvoyModes::new(request_mode, "NONE", false);
    modes.buffer_limit = Some(PRODUCTION_ENVOY_BUFFER);
    modes.grpc_max_recv = Some(PRODUCTION_MAX_BODY + PRODUCTION_GRPC_RECV_HEADROOM);
    modes
}

/// Compares bodies without printing megabytes on failure.
fn assert_identical(context: &str, sent: &[u8], received: &[u8]) {
    if sent == received {
        return;
    }
    let first_difference = sent
        .iter()
        .zip(received)
        .position(|(sent, received)| sent != received)
        .unwrap_or_else(|| sent.len().min(received.len()));
    panic!(
        "{context}: body changed: sent {} bytes, received {} bytes, first difference at byte {first_difference}",
        sent.len(),
        received.len()
    );
}

/// A body exactly at production's `max_body_bytes` reaches the backend
/// byte-for-byte. Under `BUFFERED` extproc only continues and Envoy forwards
/// its own copy; under `FULL_DUPLEX_STREAMED` extproc streams the body back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extproc_forwards_large_bodies_intact_through_envoy() {
    use crate::common::payloads::{Phase, exact_document};

    for mode in ["BUFFERED", "FULL_DUPLEX_STREAMED"] {
        let world = World::configured(production_modes(mode), NemoReply::Pass, false, |cfg| {
            cfg.server.max_body_bytes = praxis_extproc::config::MaxBodyBytes::try_from(PRODUCTION_MAX_BODY).unwrap();
        })
        .await;
        let (body, _) = exact_document(Phase::Input, PRODUCTION_MAX_BODY, INTEGRITY_SEED);
        let rejections_before = world.body_size_rejections().await;

        assert_eq!(world.post_body(body.clone(), false).await, 200, "{mode}");

        let bodies = world.bodies.lock().unwrap().clone();
        assert_eq!(bodies.len(), 1, "{mode}: exactly one request must reach the backend");
        assert_identical(mode, &body, &bodies[0]);
        assert!(
            world.nemo.calls().is_empty(),
            "{mode}: an unguarded request must not call the provider"
        );
        assert_eq!(
            world.body_size_rejections().await,
            rejections_before,
            "{mode}: an accepted body must not be counted as rejected"
        );
    }
}

/// A guarded body exactly at the input guardrail's 1 MiB cap is evaluated
/// whole and reaches the backend byte-for-byte (input-only chain, as for a
/// tenant with input checks only).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extproc_releases_guarded_bodies_intact_through_envoy() {
    use crate::common::payloads::{GUARDED_CAP, Phase, exact_document};

    for mode in ["BUFFERED", "FULL_DUPLEX_STREAMED"] {
        let world = World::configured(production_modes(mode), NemoReply::Pass, false, |cfg| {
            cfg.server.max_body_bytes = praxis_extproc::config::MaxBodyBytes::try_from(PRODUCTION_MAX_BODY).unwrap();
            cfg.filter_chains[0].filters.retain(|entry| {
                !(entry.filter_type == "ai_guardrails" && entry.config["phase"]["response"].as_bool() == Some(true))
            });
            // The whole 1 MiB prompt goes to the provider; give it a production timeout.
            for entry in &mut cfg.filter_chains[0].filters {
                if entry.filter_type == "ai_guardrails" {
                    entry.config["provider"]["timeout_ms"] = serde_yaml::Value::from(PRODUCTION_NEMO_TIMEOUT_MS);
                }
            }
        })
        .await;
        let (body, content) = exact_document(Phase::Input, GUARDED_CAP, INTEGRITY_SEED);
        let rejections_before = world.body_size_rejections().await;

        assert_eq!(world.post_body(body.clone(), true).await, 200, "{mode}");

        let calls = world.nemo.calls();
        assert_eq!(
            calls.len(),
            1,
            "{mode}: the guarded body must be evaluated exactly once"
        );
        assert!(
            calls[0]["messages"][0]["content"].as_str() == Some(content.as_str()),
            "{mode}: the provider must receive the complete decoded prompt ({} bytes)",
            content.len()
        );
        let bodies = world.bodies.lock().unwrap().clone();
        assert_eq!(bodies.len(), 1, "{mode}: exactly one request must reach the backend");
        assert_identical(mode, &body, &bodies[0]);
        assert_eq!(
            world.body_size_rejections().await,
            rejections_before,
            "{mode}: an accepted body must not be counted as rejected"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_drains_in_flight_stream_and_does_not_serve_mid_drain_requests() {
    let mut world = World::new("STREAMED", NemoReply::Pass, true).await;

    let held = world
        .request_within((false, false), false, Duration::from_secs(30))
        .send()
        .await
        .expect("the held request must reach the backend");
    assert_eq!(held.status(), 200, "the held request must be accepted before the drain");
    tokio::time::timeout(DEADLINE, world.first_frame.notified())
        .await
        .expect("the backend must hold the response open so the stream is in flight at SIGTERM");

    world.terminate_extproc();
    world.wait_not_serving().await;
    world.terminate_extproc();
    tokio::time::sleep(GOAWAY_SETTLE).await;

    let mid_drain = world
        .request_within((false, false), false, EXTPROC_TIMEOUT + DEADLINE)
        .send()
        .await
        .expect("Envoy must answer the mid-drain request before the client gives up");
    assert_eq!(
        mid_drain.status(),
        504,
        "a draining extproc must not pick up a new request, so Envoy's ext_proc timeout answers it"
    );

    world.finish.notify_one();
    let body: serde_json::Value = serde_json::from_str(&held.text().await.unwrap())
        .expect("neither the drain nor the second SIGTERM may cut the held response short");
    assert_eq!(
        body["choices"][0]["message"]["content"], "private answer",
        "the held response must arrive intact"
    );

    let status = world.wait_extproc_exit(DEADLINE).await;
    assert!(status.success(), "a clean drain must exit 0, got {status}");
    assert_eq!(
        world.requests.lock().unwrap().len(),
        1,
        "the mid-drain request must never reach the backend"
    );
    assert!(
        world.children[1].0.try_wait().unwrap().is_none(),
        "Envoy must still be running"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_reuses_the_extproc_connection_after_an_idle_period() {
    let world = World::configured(production_connection_modes("STREAMED"), NemoReply::Pass, false, |_| {}).await;
    assert_eq!(
        world.send((false, false), false).await.status(),
        200,
        "the first request must succeed"
    );
    world.assert_production_keepalive_loaded().await;
    assert_eq!(
        world.envoy_stat("cluster.extproc.upstream_cx_total").await,
        1,
        "the first request must open exactly one extproc connection"
    );

    tokio::time::sleep(keepalive_window()).await;

    let after_idle = world.send((false, false), false).await;
    assert_eq!(
        after_idle.status(),
        200,
        "the request after the idle period must succeed"
    );
    assert!(
        after_idle.text().await.unwrap().contains("private answer"),
        "the request after the idle period must return the backend's answer"
    );
    world.assert_extproc_connection_survived("after the idle period").await;
    assert_eq!(
        world.requests.lock().unwrap().len(),
        2,
        "both requests must reach the backend"
    );
}

#[rstest::rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn envoy_keeps_a_quiet_extproc_stream_alive(
    #[values("STREAMED", "BUFFERED", "FULL_DUPLEX_STREAMED")] response_mode: &str,
) {
    let world = World::configured(
        production_connection_modes(response_mode),
        NemoReply::Pass,
        true,
        |_| {},
    )
    .await;
    // Production sets BUFFERED only for output guardrails, and extproc overrides it to STREAMED when no
    // output guardrail is selected, so the BUFFERED case must select one to stay buffered.
    let buffered = response_mode == "BUFFERED";
    let request = world.request_within((false, buffered), false, keepalive_window() + DEADLINE);
    let held = tokio::spawn(async move {
        let response = request.send().await.expect(
            "the held request must get a response; it runs in its own task because in BUFFERED mode Envoy \
             sends no response headers until the body is complete",
        );
        (response.status(), response.text().await.unwrap())
    });
    tokio::time::timeout(DEADLINE, world.first_frame.notified())
        .await
        .expect("the backend must hold the response open so the extproc stream stays open");
    world.assert_production_keepalive_loaded().await;

    tokio::time::sleep(keepalive_window()).await;
    world
        .assert_extproc_connection_survived(&format!("{response_mode}: during the silence"))
        .await;

    world.finish.notify_one();
    let (status, body) = tokio::time::timeout(DEADLINE, held)
        .await
        .expect("the held response must finish once released")
        .unwrap();
    assert_eq!(
        status, 200,
        "{response_mode}: the held response must succeed after the silence"
    );
    let body: serde_json::Value = serde_json::from_str(&body)
        .unwrap_or_else(|error| panic!("{response_mode}: the quiet stream must complete, not be cut: {error}"));
    assert_eq!(
        body["choices"][0]["message"]["content"], "private answer",
        "{response_mode}: the held response must carry the backend's full answer"
    );
    let calls = world.nemo.calls();
    if buffered {
        // The output guardrail ran, so it was selected and extproc had no reason to override BUFFERED.
        assert_eq!(calls.len(), 1, "BUFFERED: exactly the output guardrail must run");
        assert_eq!(calls[0]["guardrails"]["rail_types"][0], "output");
        assert_eq!(calls[0]["messages"][0]["content"], "private answer");
    } else {
        assert!(calls.is_empty(), "{response_mode}: no guardrail is selected");
    }
    world
        .assert_extproc_connection_survived(&format!("{response_mode}: after the response"))
        .await;
}
