use super::*;
use crate::models::proto::google::protobuf::Empty;
use crate::models::proto::services::alarm_commands::{
    SnapshotResponse,
    alarm_commands_server::{AlarmCommands, AlarmCommandsServer},
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};

type RecordedCall = (String, String, Vec<String>, String, Option<Timestamp>);

struct TestAlarmCommands {
    calls: mpsc::UnboundedSender<RecordedCall>,
    fail_first: bool,
    attempts: std::sync::atomic::AtomicUsize,
}

impl TestAlarmCommands {
    fn record<T>(
        &self,
        command: &str,
        request: &Request<T>,
        devices: Vec<String>,
        user: String,
        wake: Option<Timestamp>,
    ) -> Result<Response<Empty>, Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        self.calls
            .send((command.to_owned(), authorization, devices, user, wake))
            .unwrap();
        if self.fail_first
            && self
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
        {
            return Err(Status::unavailable("retry"));
        }
        Ok(Response::new(Empty {}))
    }
}

#[tonic::async_trait]
impl AlarmCommands for TestAlarmCommands {
    async fn acknowledge(
        &self,
        request: Request<AcknowledgeRequest>,
    ) -> Result<Response<Empty>, Status> {
        let message = request.get_ref();
        self.record(
            "acknowledge",
            &request,
            message.devices.clone(),
            message.user.clone(),
            None,
        )
    }

    async fn activate(&self, request: Request<ActivateRequest>) -> Result<Response<Empty>, Status> {
        let message = request.get_ref();
        self.record(
            "activate",
            &request,
            message.devices.clone(),
            message.user.clone(),
            None,
        )
    }

    async fn bypass(&self, request: Request<BypassRequest>) -> Result<Response<Empty>, Status> {
        let message = request.get_ref();
        self.record(
            "bypass",
            &request,
            message.devices.clone(),
            message.user.clone(),
            None,
        )
    }

    async fn get_snapshot(&self, _: Request<Empty>) -> Result<Response<SnapshotResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn snooze(&self, request: Request<SnoozeRequest>) -> Result<Response<Empty>, Status> {
        let message = request.get_ref();
        self.record(
            "snooze",
            &request,
            message.devices.clone(),
            message.user.clone(),
            message.wake,
        )
    }
}

async fn start_test_server(
    fail_first: bool,
) -> (
    ControlsClient,
    mpsc::UnboundedReceiver<RecordedCall>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (calls, receiver) = mpsc::unbounded_channel();
    let (shutdown, shutdown_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(AlarmCommandsServer::new(TestAlarmCommands {
                calls,
                fail_first,
                attempts: std::sync::atomic::AtomicUsize::new(0),
            }))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });
    (ControlsClient::new(&endpoint), receiver, shutdown, server)
}

#[tokio::test]
async fn sends_all_commands_with_the_expected_payload_and_authorization() {
    let (client, mut calls, shutdown, server) = start_test_server(false).await;
    let wake = Timestamp {
        seconds: 1234,
        nanos: 0,
    };

    assert_eq!(
        client.acknowledge_alarm("device", "user").await,
        OutboundSyncResult::Succeeded
    );
    assert_eq!(
        client.activate_alarm("device", "user").await,
        OutboundSyncResult::Succeeded
    );
    assert_eq!(
        client.bypass_alarm("device", "user").await,
        OutboundSyncResult::Succeeded
    );
    assert_eq!(
        client.snooze_alarm("device", "user", wake).await,
        OutboundSyncResult::Succeeded
    );

    for (command, expected_wake) in [
        ("acknowledge", None),
        ("activate", None),
        ("bypass", None),
        ("snooze", Some(wake)),
    ] {
        assert_eq!(
            calls.recv().await.unwrap(),
            (
                command.to_owned(),
                "Bearer ".to_owned(),
                vec!["device#Epics".to_owned()],
                "user".to_owned(),
                expected_wake
            )
        );
    }
    assert!(calls.try_recv().is_err());
    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn retries_a_failed_rpc_once_with_the_same_payload() {
    let (client, mut calls, shutdown, server) = start_test_server(true).await;

    assert_eq!(
        client.activate_alarm("device", "user").await,
        OutboundSyncResult::Succeeded
    );
    let first = calls.recv().await.unwrap();
    assert_eq!(calls.recv().await.unwrap(), first);
    assert!(calls.try_recv().is_err());
    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn fails_immediately_for_an_invalid_endpoint() {
    let client = ControlsClient::new("http://[invalid");
    assert_eq!(
        client.acknowledge_alarm("device", "user").await,
        OutboundSyncResult::Failed
    );
}

#[tokio::test]
async fn should_return_failed_when_host_is_unreachable() {
    let client = ControlsClient::new("http://127.0.0.1:0");

    let result = client.acknowledge_alarm("MyDevice", "my-user").await;

    assert!(matches!(result, OutboundSyncResult::Failed));
}

#[tokio::test]
#[tracing_test::traced_test]
async fn should_log_retry_exhaustion_when_both_attempts_fail() {
    let client = ControlsClient::new("http://127.0.0.1:0");

    // Seed a fake connected client so the first attempt proceeds past connection
    // but fails on the actual RPC (unreachable host), then reconnect also fails.
    // Using an unreachable host means both the initial send and the reconnect fail.
    let result = client.bypass_alarm("MyDevice", "my-user").await;

    assert!(matches!(result, OutboundSyncResult::Failed));
    // The initial connection attempt itself fails, so we get the connection failure log
    assert!(logs_contain("Initial RPC failed. Making one more attempt."));
}
