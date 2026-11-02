//! Native unsolicited input stays independent of command response slots.
use std::{io, time::Duration};

use brz_net::{
    DecodedResponse, HandshakeStatus, Node, NodeOptions, RequestToken, RxBuffer, SessionError,
    SessionProtocol,
};
use bytes::{Buf, BufMut, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};

struct InputCodec {
    pushes: mpsc::UnboundedSender<u8>,
    failures: mpsc::UnboundedSender<SessionError<io::Error>>,
    unsolicited: bool,
    reconnect: bool,
    handshake: bool,
}

impl SessionProtocol for InputCodec {
    type Request = u8;
    type Frame = [u8; 1];
    type Response = u8;
    type Error = io::Error;

    fn accepts_unsolicited(&self) -> bool {
        self.unsolicited
    }
    fn reconnect_after_disconnect(&self) -> bool {
        self.reconnect
    }
    fn disconnected(&mut self, error: &SessionError<Self::Error>) {
        let _ = self.failures.send(error.clone());
    }
    fn begin_handshake(&mut self, dst: &mut BytesMut) -> Result<HandshakeStatus, Self::Error> {
        if self.handshake {
            dst.put_u8(b'H');
            Ok(HandshakeStatus::Pending)
        } else {
            Ok(HandshakeStatus::Ready)
        }
    }
    fn decode_handshake(
        &mut self,
        src: &mut BytesMut,
        _: &mut BytesMut,
    ) -> Result<HandshakeStatus, Self::Error> {
        if src.is_empty() {
            return Ok(HandshakeStatus::Pending);
        }
        if src.get_u8() != b'K' {
            return Err(io::Error::other("invalid handshake"));
        }
        Ok(HandshakeStatus::Ready)
    }
    fn encode(&mut self, request: u8, _: RequestToken) -> Result<[u8; 1], io::Error> {
        Ok([request])
    }
    fn decode(&mut self, src: &mut RxBuffer) -> Result<Option<DecodedResponse<u8>>, io::Error> {
        while let Some(byte) = src.byte(0) {
            src.advance(1);
            if byte == b'!' {
                return Err(io::Error::other("invalid native input"));
            }
            if byte == b'A' || !self.unsolicited {
                return Ok(Some(DecodedResponse::fifo(byte)));
            }
            self.pushes
                .send(byte)
                .map_err(|_| io::Error::other("input consumer closed"))?;
        }
        Ok(None)
    }
}

fn codec() -> (
    InputCodec,
    mpsc::UnboundedReceiver<u8>,
    mpsc::UnboundedReceiver<SessionError<io::Error>>,
) {
    let (pushes, messages) = mpsc::unbounded_channel();
    let (failures, errors) = mpsc::unbounded_channel();
    (
        InputCodec {
            pushes,
            failures,
            unsolicited: true,
            reconnect: false,
            handshake: false,
        },
        messages,
        errors,
    )
}

fn options() -> NodeOptions {
    NodeOptions {
        connect_timeout: Duration::from_secs(30),
        request_timeout: Duration::from_secs(30),
        reconnect_delay: Duration::from_secs(30),
        max_reconnect_delay: Duration::from_secs(30),
        ..Default::default()
    }
}

async fn ready<P: SessionProtocol>(node: &Node<P>) {
    timeout(Duration::from_secs(2), async {
        while !node.is_connected() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("native connection must become ready");
}

async fn byte(stream: &mut TcpStream) -> u8 {
    stream.read_u8().await.unwrap()
}

#[tokio::test]
async fn ack_and_push_in_one_packet_then_idle_push_do_not_consume_response_slots() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (release, idle) = oneshot::channel();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(byte(&mut stream).await, b'S');
        stream.write_all(b"AP").await.unwrap();
        idle.await.unwrap();
        stream.write_all(b"QR").await.unwrap();
        assert_eq!(byte(&mut stream).await, b'U');
        stream.write_all(b"A").await.unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    });
    let (protocol, mut messages, mut errors) = codec();
    let node = Node::new(address, protocol, options()).unwrap();
    ready(&node).await;
    assert_eq!(node.request(b'S').unwrap().await.unwrap(), b'A');
    assert_eq!(messages.recv().await, Some(b'P'));
    assert_eq!(node.stats().active_requests, 0);
    release.send(()).unwrap();
    assert_eq!(messages.recv().await, Some(b'Q'));
    assert_eq!(messages.recv().await, Some(b'R'));
    assert_eq!(node.stats().active_requests, 0);
    assert_eq!(node.request(b'U').unwrap().await.unwrap(), b'A');
    node.close();
    timeout(Duration::from_millis(500), node.closed())
        .await
        .unwrap();
    assert!(matches!(errors.recv().await, Some(SessionError::Closed)));
    server.await.unwrap();
}

#[tokio::test]
async fn ordinary_protocol_still_rejects_idle_payload_before_decoding_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (release, input) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        input.await.unwrap();
        stream.write_all(b"P").await.unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    });
    let (mut protocol, mut messages, mut errors) = codec();
    protocol.unsolicited = false;
    let node = Node::new(address, protocol, options()).unwrap();
    ready(&node).await;
    release.send(()).unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), errors.recv())
            .await
            .unwrap(),
        Some(SessionError::UnexpectedResponse)
    ));
    timeout(Duration::from_millis(500), node.closed())
        .await
        .unwrap();
    assert_eq!(messages.recv().await, None);
    server.await.unwrap();
}

#[tokio::test]
async fn protocol_failure_and_peer_eof_are_terminal_when_reconnect_is_disabled() {
    for invalid in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (release, stop) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stop.await.unwrap();
            if invalid {
                stream.write_all(b"!").await.unwrap();
            }
            drop(stream);
            assert!(
                timeout(Duration::from_millis(60), listener.accept())
                    .await
                    .is_err()
            );
        });
        let (protocol, _, mut errors) = codec();
        let node = Node::new(address, protocol, options()).unwrap();
        ready(&node).await;
        release.send(()).unwrap();
        let error = timeout(Duration::from_secs(1), errors.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(if invalid {
            matches!(error, SessionError::Protocol(_))
        } else {
            matches!(error, SessionError::Io(_))
        });
        timeout(Duration::from_millis(500), node.closed())
            .await
            .unwrap();
        assert_eq!(node.stats().successful_connections, 1);
        assert_eq!(node.stats().disconnects, 1);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn explicit_close_cancels_handshake_and_is_shared_by_clones() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, setup) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(byte(&mut stream).await, b'H');
        started.send(()).unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    });
    let (mut protocol, _, mut errors) = codec();
    protocol.handshake = true;
    let node = Node::new(address, protocol, options()).unwrap();
    let other = node.clone();
    setup.await.unwrap();
    node.close();
    timeout(Duration::from_millis(500), other.closed())
        .await
        .unwrap();
    assert!(!other.is_connected());
    assert!(matches!(other.request(b'S'), Err(SessionError::Closed)));
    assert!(matches!(errors.recv().await, Some(SessionError::Closed)));
    server.await.unwrap();
}

#[tokio::test]
async fn explicit_close_completes_admitted_pending_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, received) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(byte(&mut stream).await, b'S');
        started.send(()).unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    });
    let (protocol, _, _) = codec();
    let node = Node::new(address, protocol, options()).unwrap();
    ready(&node).await;
    let pending = node.request(b'S').unwrap();
    received.await.unwrap();
    node.close();
    assert!(matches!(
        timeout(Duration::from_millis(500), pending).await.unwrap(),
        Err(SessionError::Closed)
    ));
    timeout(Duration::from_millis(500), node.closed())
        .await
        .unwrap();
    assert_eq!(node.stats().active_requests, 0);
    server.await.unwrap();
}

#[tokio::test]
async fn explicit_close_cancels_the_reconnect_delay() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (protocol, _, mut errors) = codec();
    let mut protocol = protocol;
    protocol.reconnect = true;
    let node = Node::new(address, protocol, options()).unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    ready(&node).await;
    drop(stream);
    assert!(matches!(
        timeout(Duration::from_secs(1), errors.recv())
            .await
            .unwrap(),
        Some(SessionError::Io(_))
    ));
    node.close();
    timeout(Duration::from_millis(500), node.closed())
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn closing_before_the_driver_starts_prevents_connection_establishment() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (protocol, _, mut errors) = codec();
    let node = Node::new(listener.local_addr().unwrap(), protocol, options()).unwrap();
    node.close();
    timeout(Duration::from_millis(500), node.closed())
        .await
        .unwrap();
    assert!(matches!(errors.recv().await, Some(SessionError::Closed)));
    assert!(
        timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn dropping_the_last_handle_stops_a_continuously_readable_native_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (protocol, mut messages, mut errors) = codec();
    let node = Node::new(address, protocol, options()).unwrap();
    let (mut stream, _) = listener.accept().await.unwrap();
    ready(&node).await;
    let server = tokio::spawn(async move {
        let (mut reader, mut writer) = stream.split();
        let mut byte = [0];
        loop {
            tokio::select! {
                result = reader.read(&mut byte) => {
                    match result {
                        Ok(0) => {}
                        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
                        other => panic!("closed native socket returned {other:?}"),
                    }
                    break;
                }
                result = writer.write_all(&[b'P'; 2048]) => {
                    if result.is_err() { break; }
                }
            }
        }
    });
    assert_eq!(
        timeout(Duration::from_secs(1), messages.recv())
            .await
            .unwrap(),
        Some(b'P')
    );
    drop(node);
    assert!(matches!(
        timeout(Duration::from_millis(500), errors.recv())
            .await
            .unwrap(),
        Some(SessionError::Closed)
    ));
    timeout(Duration::from_millis(500), server)
        .await
        .unwrap()
        .unwrap();
}
