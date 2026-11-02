use std::{
    collections::VecDeque,
    fmt,
    future::poll_fn,
    io::IoSlice,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::{Buf, BufMut, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, tcp::ReadHalf},
    runtime::Handle,
    sync::{mpsc, watch},
    time::{self, Instant, MissedTickBehavior},
};

use crate::{
    Correlation, HandshakeStatus, NetError, RequestTarget, RequestToken, ResponseFuture, Result,
    RxBuffer, SessionError, SessionProtocol, TimedResponseFuture,
    completion::{CompletionTable, MAX_IN_FLIGHT},
    rx::DEFAULT_MAX_RX_BUFFER_CAPACITY,
};

const DEFAULT_READ_BUFFER_CAPACITY: usize = 2 * 1024;
const RX_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60);
const MAX_WRITE_VECTORS: usize = 64;

type ResponseResult<P> = std::result::Result<
    <P as SessionProtocol>::Response,
    SessionError<<P as SessionProtocol>::Error>,
>;

/// Aborts a response slot unless its request has been published to the driver.
/// This also covers unwinding from a caller-provided request builder.
struct ResponseReservation<T> {
    future: Option<ResponseFuture<T>>,
}

impl<T> ResponseReservation<T> {
    fn new(future: ResponseFuture<T>) -> Self {
        Self {
            future: Some(future),
        }
    }

    fn publish(mut self) -> ResponseFuture<T> {
        self.future.take().expect("response reservation is present")
    }
}

impl<T> Drop for ResponseReservation<T> {
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            future.abort();
        }
    }
}

/// Runtime policy for one physical node and its one persistent connection.
#[derive(Clone, Copy, Debug)]
pub struct NodeOptions {
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    pub reconnect_delay: Duration,
    pub max_reconnect_delay: Duration,
    pub tcp_nodelay: bool,
    pub read_buffer_capacity: usize,
    pub max_read_buffer_capacity: usize,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_millis(500),
            connect_timeout: Duration::from_secs(2),
            reconnect_delay: Duration::from_millis(50),
            max_reconnect_delay: Duration::from_secs(2),
            tcp_nodelay: true,
            read_buffer_capacity: DEFAULT_READ_BUFFER_CAPACITY,
            max_read_buffer_capacity: DEFAULT_MAX_RX_BUFFER_CAPACITY,
        }
    }
}

impl NodeOptions {
    fn validate(self) -> Result<Self> {
        if self.request_timeout.is_zero() {
            return Err(NetError::InvalidConfig(
                "request_timeout must be greater than zero".into(),
            ));
        }
        if self.connect_timeout.is_zero() {
            return Err(NetError::InvalidConfig(
                "connect_timeout must be greater than zero".into(),
            ));
        }
        if self.reconnect_delay.is_zero() {
            return Err(NetError::InvalidConfig(
                "reconnect_delay must be greater than zero".into(),
            ));
        }
        if self.max_reconnect_delay < self.reconnect_delay {
            return Err(NetError::InvalidConfig(
                "max_reconnect_delay must be at least reconnect_delay".into(),
            ));
        }
        if self.read_buffer_capacity == 0 {
            return Err(NetError::InvalidConfig(
                "read_buffer_capacity must be greater than zero".into(),
            ));
        }
        if !self.read_buffer_capacity.is_power_of_two()
            || !self.max_read_buffer_capacity.is_power_of_two()
            || self.max_read_buffer_capacity < self.read_buffer_capacity
        {
            return Err(NetError::InvalidConfig(
                "receive buffer capacities must be powers of two and max must be at least initial"
                    .into(),
            ));
        }
        Ok(self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeStats {
    pub connected: bool,
    pub active_requests: usize,
    pub successful_connections: u64,
    pub disconnects: u64,
}

/// Receives low-frequency connection lifecycle transitions from one physical node.
///
/// Implementations run on the node's connection driver and must complete quickly. The callback is
/// never invoked for repeated connection failures while the node remains disconnected.
pub trait NodeConnectionObserver: Send + Sync + 'static {
    fn on_connection_state_change(&self, connected: bool);
}

/// Cloneable, fail-fast request handle for one physical endpoint.
///
/// Exactly one background task owns exactly one TCP stream for this node.
pub struct Node<P: SessionProtocol> {
    inner: Arc<NodeInner<P>>,
}

struct NodeInner<P: SessionProtocol> {
    requests: mpsc::Sender<Envelope<P>>,
    shared: Arc<Shared<P>>,
    endpoint: std::net::SocketAddr,
}

struct Shared<P: SessionProtocol> {
    completions: Arc<CompletionTable<ResponseResult<P>>>,
    connected: AtomicBool,
    connection_generation: AtomicU64,
    successful_connections: AtomicU64,
    disconnects: AtomicU64,
    shutdown: watch::Sender<bool>,
    finished: watch::Sender<bool>,
}

impl<P: SessionProtocol> Drop for NodeInner<P> {
    fn drop(&mut self) {
        self.shared.shutdown.send_replace(true);
    }
}

struct DriverCompletion<P: SessionProtocol>(Arc<Shared<P>>);

impl<P: SessionProtocol> Drop for DriverCompletion<P> {
    fn drop(&mut self) {
        self.0.connected.store(false, Ordering::Release);
        self.0.shutdown.send_replace(true);
        self.0.finished.send_replace(true);
    }
}

impl<P: SessionProtocol> Clone for Node<P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<P: SessionProtocol> Node<P> {
    pub fn new(endpoint: std::net::SocketAddr, protocol: P, options: NodeOptions) -> Result<Self> {
        Self::new_inner(endpoint, protocol, options, None)
    }

    /// Creates a node that reports successful connection and disconnection transitions.
    pub fn new_observed(
        endpoint: std::net::SocketAddr,
        protocol: P,
        options: NodeOptions,
        observer: Arc<dyn NodeConnectionObserver>,
    ) -> Result<Self> {
        Self::new_inner(endpoint, protocol, options, Some(observer))
    }

    fn new_inner(
        endpoint: std::net::SocketAddr,
        protocol: P,
        options: NodeOptions,
        observer: Option<Arc<dyn NodeConnectionObserver>>,
    ) -> Result<Self> {
        let options = options.validate()?;
        let runtime = Handle::try_current().map_err(|_| NetError::NoRuntime)?;
        let completions = CompletionTable::new();
        let shared = Arc::new(Shared {
            completions,
            connected: AtomicBool::new(false),
            connection_generation: AtomicU64::new(0),
            successful_connections: AtomicU64::new(0),
            disconnects: AtomicU64::new(0),
            shutdown: watch::channel(false).0,
            finished: watch::channel(false).0,
        });
        let (requests, request_rx) = mpsc::channel(MAX_IN_FLIGHT);
        let driver = ConnectionDriver::new(
            endpoint,
            protocol,
            options,
            request_rx,
            shared.clone(),
            observer,
        );
        let completion = DriverCompletion(shared.clone());
        runtime.spawn(async move {
            let _completion = completion;
            driver.run().await;
        });

        Ok(Self {
            inner: Arc::new(NodeInner {
                requests,
                shared,
                endpoint,
            }),
        })
    }

    /// Submit without waiting for queue capacity. The returned Future only
    /// waits for the response already admitted by this call.
    #[inline]
    pub fn request(
        &self,
        request: P::Request,
    ) -> std::result::Result<ResponseFuture<ResponseResult<P>>, SessionError<P::Error>> {
        self.request_with(|| request)
    }

    /// Reserve bounded request capacity before constructing the request.
    ///
    /// `build` runs synchronously only after this node is connected and its
    /// MPSC queue has capacity. This lets protocol clients postpone their final
    /// serialization until the request has passed the fail-fast admission
    /// checks.
    #[inline]
    pub fn request_with<F>(
        &self,
        build: F,
    ) -> std::result::Result<ResponseFuture<ResponseResult<P>>, SessionError<P::Error>>
    where
        F: FnOnce() -> P::Request,
    {
        self.request_with_capture(build, false)
    }

    /// Reserve and submit one request while retaining driver-side send timing.
    #[inline]
    pub fn request_with_timing<F>(
        &self,
        build: F,
    ) -> std::result::Result<TimedResponseFuture<ResponseResult<P>>, SessionError<P::Error>>
    where
        F: FnOnce() -> P::Request,
    {
        self.request_with_capture(build, true)
            .map(ResponseFuture::with_timing)
    }

    fn request_with_capture<F>(
        &self,
        build: F,
        capture_timing: bool,
    ) -> std::result::Result<ResponseFuture<ResponseResult<P>>, SessionError<P::Error>>
    where
        F: FnOnce() -> P::Request,
    {
        if *self.inner.shared.shutdown.borrow() {
            return Err(SessionError::Closed);
        }
        if !self.inner.shared.connected.load(Ordering::Acquire) {
            return Err(SessionError::Unavailable);
        }
        let connection_generation = self
            .inner
            .shared
            .connection_generation
            .load(Ordering::Acquire);

        let permit = match self.inner.requests.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => return Err(SessionError::Busy),
            Err(mpsc::error::TrySendError::Closed(())) => return Err(SessionError::Closed),
        };

        let Some((token, future)) = self.inner.shared.completions.reserve() else {
            return Err(SessionError::Busy);
        };
        if capture_timing {
            self.inner.shared.completions.enable_timing(token);
        }
        let future = ResponseReservation::new(future);

        // Close the race with a disconnect between the first availability
        // check and queue reservation. In particular, do not serialize a
        // request for a connection generation that can no longer send it.
        if *self.inner.shared.shutdown.borrow() {
            return Err(SessionError::Closed);
        }
        if !self.inner.shared.connected.load(Ordering::Acquire)
            || self
                .inner
                .shared
                .connection_generation
                .load(Ordering::Acquire)
                != connection_generation
        {
            return Err(SessionError::Unavailable);
        }

        let request = build();

        // Reservation and request construction are lock-free, but a disconnect
        // may still win between them. Never publish that frame to a new stream.
        if *self.inner.shared.shutdown.borrow() {
            return Err(SessionError::Closed);
        }
        if !self.inner.shared.connected.load(Ordering::Acquire)
            || self
                .inner
                .shared
                .connection_generation
                .load(Ordering::Acquire)
                != connection_generation
        {
            return Err(SessionError::Unavailable);
        }

        let envelope = Envelope {
            token,
            connection_generation,
            request: Some(request),
            capture_timing,
            cancellation: Some(self.inner.shared.completions.clone()),
        };
        self.publish(permit, envelope);
        Ok(future.publish())
    }

    fn publish(&self, permit: mpsc::Permit<'_, Envelope<P>>, envelope: Envelope<P>) {
        let token = envelope.token;
        let generation = envelope.connection_generation;
        permit.send(envelope);
        // A previously reserved permit can publish after the receiver has
        // exited. Tokio need not drop that queued value while senders remain,
        // so the publishing caller must resolve this final close race too.
        let failure = if *self.inner.shared.shutdown.borrow() {
            Some(SessionError::Closed)
        } else if !self.inner.shared.connected.load(Ordering::Acquire)
            || self
                .inner
                .shared
                .connection_generation
                .load(Ordering::Acquire)
                != generation
        {
            Some(SessionError::Unavailable)
        } else {
            None
        };
        if let Some(error) = failure {
            self.inner.shared.completions.complete(token, Err(error));
        }
    }

    /// Submit one finite request pipeline without waiting for queue capacity.
    ///
    /// Admission is all-or-nothing: queue permits and response slots for every
    /// request are reserved before any envelope is published to the driver.
    /// Each returned future still owns an independent completion token and
    /// request deadline.
    pub fn request_batch(
        &self,
        requests: Vec<P::Request>,
    ) -> std::result::Result<Vec<ResponseFuture<ResponseResult<P>>>, SessionError<P::Error>> {
        self.request_batch_capture(requests, false)
    }

    /// Submit a finite request pipeline while retaining driver-side timing for
    /// every independently completed request.
    pub fn request_batch_with_timing(
        &self,
        requests: Vec<P::Request>,
    ) -> std::result::Result<Vec<TimedResponseFuture<ResponseResult<P>>>, SessionError<P::Error>>
    {
        self.request_batch_capture(requests, true).map(|responses| {
            responses
                .into_iter()
                .map(ResponseFuture::with_timing)
                .collect()
        })
    }

    fn request_batch_capture(
        &self,
        requests: Vec<P::Request>,
        capture_timing: bool,
    ) -> std::result::Result<Vec<ResponseFuture<ResponseResult<P>>>, SessionError<P::Error>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        if requests.len() > MAX_IN_FLIGHT {
            return Err(SessionError::Busy);
        }
        if *self.inner.shared.shutdown.borrow() {
            return Err(SessionError::Closed);
        }
        if !self.inner.shared.connected.load(Ordering::Acquire) {
            return Err(SessionError::Unavailable);
        }
        let connection_generation = self
            .inner
            .shared
            .connection_generation
            .load(Ordering::Acquire);

        let permits = match self.inner.requests.try_reserve_many(requests.len()) {
            Ok(permits) => permits,
            Err(mpsc::error::TrySendError::Full(())) => return Err(SessionError::Busy),
            Err(mpsc::error::TrySendError::Closed(())) => return Err(SessionError::Closed),
        };

        let mut responses = Vec::with_capacity(requests.len());
        for _ in 0..requests.len() {
            let Some((token, future)) = self.inner.shared.completions.reserve() else {
                return Err(SessionError::Busy);
            };
            if capture_timing {
                self.inner.shared.completions.enable_timing(token);
            }
            responses.push(ResponseReservation::new(future));
        }

        if *self.inner.shared.shutdown.borrow() {
            return Err(SessionError::Closed);
        }
        if !self.inner.shared.connected.load(Ordering::Acquire)
            || self
                .inner
                .shared
                .connection_generation
                .load(Ordering::Acquire)
                != connection_generation
        {
            return Err(SessionError::Unavailable);
        }

        let mut published = Vec::with_capacity(requests.len());
        for ((permit, request), response) in permits.zip(requests).zip(responses) {
            let token = response
                .future
                .as_ref()
                .expect("response reservation is present")
                .request_token();
            self.publish(
                permit,
                Envelope {
                    token,
                    connection_generation,
                    request: Some(request),
                    capture_timing,
                    cancellation: Some(self.inner.shared.completions.clone()),
                },
            );
            published.push(response.publish());
        }
        Ok(published)
    }

    #[inline]
    pub fn is_connected(&self) -> bool {
        self.inner.shared.connected.load(Ordering::Acquire) && !*self.inner.shared.shutdown.borrow()
    }

    /// Close this physical node for every clone and cancel ongoing setup or I/O.
    /// Already admitted requests fail with `SessionError::Closed`. This method
    /// initiates closure synchronously; use `closed` to await resource release.
    pub fn close(&self) {
        self.inner.shared.connected.store(false, Ordering::Release);
        self.inner.shared.shutdown.send_replace(true);
    }

    /// Wait until the connection driver exits and releases its TCP stream.
    /// This does not itself initiate closure and is safe before or after close.
    pub async fn closed(&self) {
        let mut finished = self.inner.shared.finished.subscribe();
        let _ = finished.wait_for(|done| *done).await;
    }

    #[inline]
    pub fn endpoint(&self) -> std::net::SocketAddr {
        self.inner.endpoint
    }

    pub fn stats(&self) -> NodeStats {
        NodeStats {
            connected: self.is_connected(),
            active_requests: self.inner.shared.completions.active(),
            successful_connections: self
                .inner
                .shared
                .successful_connections
                .load(Ordering::Relaxed),
            disconnects: self.inner.shared.disconnects.load(Ordering::Relaxed),
        }
    }
}

impl<P: SessionProtocol> fmt::Debug for Node<P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Node")
            .field("endpoint", &self.endpoint())
            .field("stats", &self.stats())
            .finish()
    }
}

impl<K: ?Sized, P: SessionProtocol> RequestTarget<K> for Node<P> {
    type Request = P::Request;
    type Response = P::Response;
    type Error = P::Error;
    type Future = ResponseFuture<ResponseResult<P>>;

    #[inline]
    fn request_for(
        &self,
        _key: &K,
        request: Self::Request,
    ) -> std::result::Result<Self::Future, SessionError<Self::Error>> {
        self.request(request)
    }
}

struct Envelope<P: SessionProtocol> {
    token: RequestToken,
    connection_generation: u64,
    request: Option<P::Request>,
    capture_timing: bool,
    cancellation: Option<Arc<CompletionTable<ResponseResult<P>>>>,
}

impl<P: SessionProtocol> Drop for Envelope<P> {
    fn drop(&mut self) {
        // A close can win after a caller reserves a queue permit but before
        // it publishes the envelope. Dropping the closed receiver must also
        // complete such late publications rather than leave futures hanging.
        if let Some(table) = &self.cancellation {
            table.complete(self.token, Err(SessionError::Closed));
        }
    }
}

#[derive(Clone, Copy)]
struct Pending {
    token: RequestToken,
    deadline: Instant,
    capture_timing: bool,
}

enum DriveError<E> {
    Io(std::io::Error),
    Protocol(E),
    Timeout,
    Closed,
    UnexpectedResponse,
}

struct WriteQueue<F> {
    frames: VecDeque<F>,
    front_offset: usize,
}

impl<F: AsRef<[u8]>> WriteQueue<F> {
    fn new() -> Self {
        Self {
            frames: VecDeque::new(),
            front_offset: 0,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    #[inline]
    fn push(&mut self, frame: F) -> bool {
        if frame.as_ref().is_empty() {
            return false;
        }
        self.frames.push_back(frame);
        true
    }

    fn poll_write<W: AsyncWrite + Unpin>(
        &mut self,
        cx: &mut Context<'_>,
        writer: &mut W,
    ) -> Poll<std::io::Result<usize>> {
        let count = self.frames.len().min(MAX_WRITE_VECTORS);
        let written = if writer.is_write_vectored() && count > 1 {
            let mut slices = [IoSlice::new(&[]); MAX_WRITE_VECTORS];
            for (index, frame) in self.frames.iter().take(count).enumerate() {
                let bytes = frame.as_ref();
                slices[index] = if index == 0 {
                    IoSlice::new(&bytes[self.front_offset..])
                } else {
                    IoSlice::new(bytes)
                };
            }
            ready!(Pin::new(&mut *writer).poll_write_vectored(cx, &slices[..count]))?
        } else {
            let frame = self.frames.front().expect("write queue is not empty");
            ready!(Pin::new(&mut *writer).poll_write(cx, &frame.as_ref()[self.front_offset..]))?
        };
        self.advance(written);
        Poll::Ready(Ok(written))
    }

    fn advance(&mut self, mut written: usize) {
        while written > 0 {
            let frame = self.frames.front().expect("socket wrote queued bytes");
            let remaining = frame.as_ref().len() - self.front_offset;
            if written < remaining {
                self.front_offset += written;
                return;
            }
            written -= remaining;
            self.frames.pop_front();
            self.front_offset = 0;
        }
    }

    fn clear(&mut self) {
        self.frames.clear();
        self.front_offset = 0;
    }
}

mod driver;
use driver::ConnectionDriver;
#[cfg(test)]
use driver::maintenance_jitter;

#[cfg(test)]
mod tests {
    use std::{
        io::IoSlice,
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    use tokio::io::AsyncWrite;

    use super::{
        MAX_WRITE_VECTORS, NodeOptions, RX_MAINTENANCE_INTERVAL, WriteQueue, maintenance_jitter,
    };

    struct IdleCodec;

    impl crate::SessionProtocol for IdleCodec {
        type Request = u8;
        type Frame = [u8; 1];
        type Response = u8;
        type Error = std::convert::Infallible;

        fn encode(&mut self, request: u8, _: crate::RequestToken) -> Result<[u8; 1], Self::Error> {
            Ok([request])
        }

        fn decode(
            &mut self,
            _: &mut crate::RxBuffer,
        ) -> Result<Option<crate::DecodedResponse<u8>>, Self::Error> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_late_ready_flag_cannot_reopen_closed_admission() {
        use std::sync::atomic::Ordering;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = super::Node::new(
            listener.local_addr().unwrap(),
            IdleCodec,
            NodeOptions::default(),
        )
        .unwrap();
        node.inner.shared.connected.store(true, Ordering::Release);
        let result = node.request_with(|| {
            node.close();
            // Model a handshake completion racing after close's ready reset.
            node.inner.shared.connected.store(true, Ordering::Release);
            1
        });
        assert!(matches!(result, Err(crate::SessionError::Closed)));
        assert!(!node.is_connected());
        assert_eq!(node.stats().active_requests, 0);
        assert!(matches!(
            node.request_with(|| panic!("closed admission must not run a builder")),
            Err(crate::SessionError::Closed)
        ));
        assert!(matches!(
            node.request_batch(vec![1, 2]),
            Err(crate::SessionError::Closed)
        ));
        node.closed().await;
    }

    #[tokio::test]
    async fn a_reserved_queue_permit_published_after_close_completes_its_future() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = super::Node::new(
            listener.local_addr().unwrap(),
            IdleCodec,
            NodeOptions::default(),
        )
        .unwrap();
        let permit = node.inner.requests.try_reserve().unwrap();
        let (token, response) = node.inner.shared.completions.reserve().unwrap();
        node.close();
        node.closed().await;
        node.publish(
            permit,
            super::Envelope {
                token,
                connection_generation: 0,
                request: Some(1),
                capture_timing: false,
                cancellation: Some(node.inner.shared.completions.clone()),
            },
        );
        assert!(matches!(response.await, Err(crate::SessionError::Closed)));
        assert_eq!(node.stats().active_requests, 0);
    }

    #[derive(Default)]
    struct CountingWriter {
        direct_calls: usize,
        vectored_calls: usize,
        maximum_write: usize,
    }

    impl AsyncWrite for CountingWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.direct_calls += 1;
            Poll::Ready(Ok(bytes.len().min(self.maximum_write)))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            slices: &[IoSlice<'_>],
        ) -> Poll<std::io::Result<usize>> {
            self.vectored_calls += 1;
            let length = slices.iter().map(|slice| slice.len()).sum::<usize>();
            Poll::Ready(Ok(length.min(self.maximum_write)))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn one_frame_uses_direct_write_and_multiple_frames_use_writev() {
        let mut cx = Context::from_waker(Waker::noop());
        let mut writer = CountingWriter {
            maximum_write: usize::MAX,
            ..CountingWriter::default()
        };
        let mut writes = WriteQueue::new();

        assert!(writes.push(&b"one"[..]));
        assert!(matches!(
            writes.poll_write(&mut cx, &mut writer),
            Poll::Ready(Ok(3))
        ));
        assert_eq!(writer.direct_calls, 1);
        assert_eq!(writer.vectored_calls, 0);

        assert!(writes.push(&b"two"[..]));
        assert!(writes.push(&b"three"[..]));
        assert!(matches!(
            writes.poll_write(&mut cx, &mut writer),
            Poll::Ready(Ok(8))
        ));
        assert_eq!(writer.direct_calls, 1);
        assert_eq!(writer.vectored_calls, 1);
        assert!(writes.is_empty());
    }

    #[test]
    fn partial_write_preserves_the_remaining_frame_offset() {
        let mut cx = Context::from_waker(Waker::noop());
        let mut writer = CountingWriter {
            maximum_write: 4,
            ..CountingWriter::default()
        };
        let mut writes = WriteQueue::new();
        assert!(writes.push(&b"abc"[..]));
        assert!(writes.push(&b"def"[..]));

        assert!(matches!(
            writes.poll_write(&mut cx, &mut writer),
            Poll::Ready(Ok(4))
        ));
        assert_eq!(writer.vectored_calls, 1);
        assert_eq!(writes.frames.len(), 1);
        assert_eq!(writes.front_offset, 1);

        assert!(matches!(
            writes.poll_write(&mut cx, &mut writer),
            Poll::Ready(Ok(2))
        ));
        assert_eq!(writer.direct_calls, 1);
        assert!(writes.is_empty());
    }

    #[test]
    fn defaults_use_a_two_kib_receive_ring() {
        let options = NodeOptions::default();

        assert_eq!(options.read_buffer_capacity, 2 * 1024);
        assert!(options.validate().is_ok());
    }

    #[test]
    fn writev_stack_array_accepts_sixty_four_frames() {
        assert_eq!(MAX_WRITE_VECTORS, 64);
    }

    #[test]
    fn maintenance_jitter_is_stable_and_bounded() {
        let first = "127.0.0.1:6379".parse().unwrap();
        let second = "127.0.0.2:6379".parse().unwrap();

        assert_eq!(maintenance_jitter(first), maintenance_jitter(first));
        assert!(maintenance_jitter(first) < RX_MAINTENANCE_INTERVAL);
        assert!(maintenance_jitter(second) < RX_MAINTENANCE_INTERVAL);
        assert_ne!(maintenance_jitter(first), maintenance_jitter(second));
    }
}
