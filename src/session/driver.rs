//! Own one physical connection, cancellation, protocol setup and native reads.
use super::*;

pub(super) struct ConnectionDriver<P: SessionProtocol> {
    endpoint: std::net::SocketAddr,
    protocol: P,
    options: NodeOptions,
    requests: mpsc::Receiver<Envelope<P>>,
    shared: Arc<Shared<P>>,
    observer: Option<Arc<dyn NodeConnectionObserver>>,
    read_buffer: RxBuffer,
    writes: WriteQueue<P::Frame>,
    batch: VecDeque<Envelope<P>>,
}

impl<P: SessionProtocol> ConnectionDriver<P> {
    pub(super) fn new(
        endpoint: std::net::SocketAddr,
        protocol: P,
        options: NodeOptions,
        requests: mpsc::Receiver<Envelope<P>>,
        shared: Arc<Shared<P>>,
        observer: Option<Arc<dyn NodeConnectionObserver>>,
    ) -> Self {
        Self {
            endpoint,
            protocol,
            options,
            requests,
            shared,
            observer,
            read_buffer: RxBuffer::new(
                options.read_buffer_capacity,
                options.max_read_buffer_capacity,
            ),
            writes: WriteQueue::new(),
            batch: VecDeque::new(),
        }
    }

    pub(super) async fn run(mut self) {
        let mut reconnect_delay = self.options.reconnect_delay;
        loop {
            let mut shutdown = self.shared.shutdown.subscribe();
            let connected = tokio::select! {
                biased;
                _ = closing(&mut shutdown) => Err(DriveError::Closed),
                result = Self::connect(self.endpoint, self.options) => result.map_err(DriveError::Io),
            };
            let mut stream = match connected {
                Ok(stream) => stream,
                Err(error) => {
                    let closed = matches!(error, DriveError::Closed);
                    let error = session_error(error, self.options.connect_timeout);
                    tracing::debug!(endpoint = %self.endpoint, %error, "session connect failed");
                    self.protocol.disconnected(&error);
                    self.fail_queued(error);
                    if closed || !self.protocol.reconnect_after_disconnect() {
                        return;
                    }
                    if !self.wait_disconnected(reconnect_delay).await {
                        self.protocol.disconnected(&SessionError::Closed);
                        return;
                    }
                    reconnect_delay = next_delay(reconnect_delay, self.options.max_reconnect_delay);
                    continue;
                }
            };

            self.protocol.reset();
            self.read_buffer.reset();
            let setup = tokio::select! {
                biased;
                _ = closing(&mut shutdown) => Err(DriveError::Closed),
                result = self.handshake(&mut stream) => result,
            };
            if let Err(error) = setup {
                let closed = matches!(error, DriveError::Closed);
                if !closed {
                    self.log_establish_error(&error);
                }
                let error = session_error(error, self.options.connect_timeout);
                self.protocol.disconnected(&error);
                self.fail_queued(error);
                drop(stream);
                if closed || !self.protocol.reconnect_after_disconnect() {
                    return;
                }
                if !self.wait_disconnected(reconnect_delay).await {
                    self.protocol.disconnected(&SessionError::Closed);
                    return;
                }
                reconnect_delay = next_delay(reconnect_delay, self.options.max_reconnect_delay);
                continue;
            }

            if *self.shared.shutdown.borrow() {
                self.protocol.disconnected(&SessionError::Closed);
                self.fail_queued(SessionError::Closed);
                drop(stream);
                return;
            }
            reconnect_delay = self.options.reconnect_delay;
            self.shared
                .connection_generation
                .fetch_add(1, Ordering::AcqRel);
            self.shared
                .successful_connections
                .fetch_add(1, Ordering::Relaxed);
            self.shared.connected.store(true, Ordering::Release);
            if let Some(observer) = &self.observer {
                observer.on_connection_state_change(true);
            }

            let mut pending = VecDeque::with_capacity(MAX_IN_FLIGHT);
            let result = self.drive(&mut stream, &mut pending).await;
            self.shared.connected.store(false, Ordering::Release);
            if let Some(observer) = &self.observer {
                observer.on_connection_state_change(false);
            }

            let closed = matches!(result, DriveError::Closed);
            let error = session_error(result, self.options.request_timeout);
            self.protocol.disconnected(&error);
            self.fail_pending(&mut pending, error.clone());
            self.writes.clear();
            self.fail_queued(error);
            drop(stream);

            if closed {
                return;
            }
            self.shared.disconnects.fetch_add(1, Ordering::Relaxed);
            if !self.protocol.reconnect_after_disconnect() {
                return;
            }
            if !self.wait_disconnected(reconnect_delay).await {
                self.protocol.disconnected(&SessionError::Closed);
                return;
            }
        }
    }

    async fn connect(
        endpoint: std::net::SocketAddr,
        options: NodeOptions,
    ) -> std::io::Result<TcpStream> {
        let stream = time::timeout(options.connect_timeout, TcpStream::connect(endpoint))
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "TCP connect timed out")
            })??;
        stream.set_nodelay(options.tcp_nodelay)?;
        Ok(stream)
    }

    async fn handshake(
        &mut self,
        stream: &mut TcpStream,
    ) -> std::result::Result<(), DriveError<P::Error>> {
        let mut write_buffer = BytesMut::new();
        let mut status = self
            .protocol
            .begin_handshake(&mut write_buffer)
            .map_err(DriveError::Protocol)?;
        if status == HandshakeStatus::Ready && write_buffer.is_empty() {
            return Ok(());
        }

        let mut read_buffer = BytesMut::new();
        let (mut reader, mut writer) = stream.split();
        let timeout = time::sleep(self.options.connect_timeout);
        tokio::pin!(timeout);
        loop {
            if status == HandshakeStatus::Ready && write_buffer.is_empty() {
                return Ok(());
            }

            tokio::select! {
                biased;

                _ = &mut timeout => return Err(DriveError::Timeout),

                read = reader.read_buf(&mut read_buffer), if status == HandshakeStatus::Pending => {
                    match read {
                        Ok(0) => return Err(DriveError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof))),
                        Ok(_) => {
                            status = self
                                .protocol
                                .decode_handshake(&mut read_buffer, &mut write_buffer)
                                .map_err(DriveError::Protocol)?;
                        }
                        Err(error) => return Err(DriveError::Io(error)),
                    }
                }

                write = writer.write(&write_buffer), if !write_buffer.is_empty() => {
                    match write {
                        Ok(0) => return Err(DriveError::Io(std::io::Error::from(std::io::ErrorKind::WriteZero))),
                        Ok(length) => write_buffer.advance(length),
                        Err(error) => return Err(DriveError::Io(error)),
                    }
                }
            }
        }
    }

    fn log_establish_error(&self, error: &DriveError<P::Error>) {
        match error {
            DriveError::Io(error) => {
                tracing::debug!(endpoint = %self.endpoint, %error, "session handshake I/O failed");
            }
            DriveError::Protocol(error) => {
                tracing::debug!(endpoint = %self.endpoint, %error, "session handshake protocol failed");
            }
            DriveError::Timeout => {
                tracing::debug!(endpoint = %self.endpoint, "session handshake timed out");
            }
            DriveError::Closed | DriveError::UnexpectedResponse => {
                unreachable!("handshake cannot produce a request-stream state error");
            }
        }
    }

    async fn drive(
        &mut self,
        stream: &mut TcpStream,
        pending: &mut VecDeque<Pending>,
    ) -> DriveError<P::Error> {
        let (mut reader, mut writer) = stream.split();
        let timeout = time::sleep_until(far_future());
        tokio::pin!(timeout);
        let first_maintenance = Instant::now() + maintenance_jitter(self.endpoint);
        let mut maintenance = time::interval_at(first_maintenance, RX_MAINTENANCE_INTERVAL);
        maintenance.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut shutdown = self.shared.shutdown.subscribe();

        loop {
            if let Some(deadline) = pending.front().map(|pending| pending.deadline)
                && timeout.deadline() != deadline
            {
                timeout.as_mut().reset(deadline);
            }

            tokio::select! {
                biased;

                _ = closing(&mut shutdown) => return DriveError::Closed,

                _ = &mut timeout, if !pending.is_empty() => {
                    return DriveError::Timeout;
                }

                read = read_socket(&mut reader, &mut self.read_buffer,
                    !pending.is_empty() || self.protocol.accepts_unsolicited()) => {
                    match read {
                        Ok(SocketRead::Response(outcome)) => {
                            if let Err(error) = self.decode_responses(pending) {
                                return error;
                            }
                            if self.read_buffer.is_full()
                                && let Err(error) = self.read_buffer.reserve(1)
                            {
                                return DriveError::Io(invalid_data(error));
                            }
                            if outcome == DrainOutcome::Eof {
                                return DriveError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                            }
                        }
                        Ok(SocketRead::IdleEof) => {
                            return DriveError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                        }
                        Ok(SocketRead::IdleData) => return DriveError::UnexpectedResponse,
                        Err(error) => return DriveError::Io(error),
                    }
                }

                write = poll_fn(|cx| self.writes.poll_write(cx, &mut writer)), if !self.writes.is_empty() => {
                    match write {
                        Ok(0) => return DriveError::Io(std::io::Error::from(std::io::ErrorKind::WriteZero)),
                        Ok(_) => {}
                        Err(error) => return DriveError::Io(error),
                    }
                }

                request = self.requests.recv() => {
                    let Some(request) = request else {
                        return DriveError::Closed;
                    };
                    self.batch.push_back(request);
                    while self.batch.len() < MAX_WRITE_VECTORS {
                        match self.requests.try_recv() {
                            Ok(request) => self.batch.push_back(request),
                            Err(mpsc::error::TryRecvError::Empty) => break,
                            Err(mpsc::error::TryRecvError::Disconnected) => break,
                        }
                    }
                    self.encode_batch(pending);
                }

                _ = maintenance.tick() => {
                    self.read_buffer.shrink();
                }

            }
        }
    }

    fn encode_batch(&mut self, pending: &mut VecDeque<Pending>) {
        while let Some(mut envelope) = self.batch.pop_front() {
            if envelope.connection_generation
                != self.shared.connection_generation.load(Ordering::Acquire)
            {
                self.shared
                    .completions
                    .complete(envelope.token, Err(SessionError::Unavailable));
                continue;
            }
            match self.protocol.encode(
                envelope.request.take().expect("queued request"),
                envelope.token,
            ) {
                Ok(frame) => {
                    if !self.writes.push(frame) {
                        self.shared
                            .completions
                            .complete(envelope.token, Err(SessionError::EmptyRequestFrame));
                        continue;
                    }
                    if envelope.capture_timing {
                        self.shared.completions.mark_sent(envelope.token);
                    }
                    pending.push_back(Pending {
                        token: envelope.token,
                        deadline: Instant::now() + self.options.request_timeout,
                        capture_timing: envelope.capture_timing,
                    });
                    envelope.cancellation = None;
                }
                Err(error) => {
                    self.shared
                        .completions
                        .complete(envelope.token, Err(SessionError::Protocol(Arc::new(error))));
                }
            }
        }
    }

    fn decode_responses(
        &mut self,
        pending: &mut VecDeque<Pending>,
    ) -> std::result::Result<(), DriveError<P::Error>> {
        loop {
            let decoded = self
                .protocol
                .decode(&mut self.read_buffer)
                .map_err(DriveError::Protocol)?;
            let Some(decoded) = decoded else {
                return Ok(());
            };

            match decoded.correlation {
                Correlation::Fifo => {
                    let Some(request) = pending.pop_front() else {
                        return Err(DriveError::UnexpectedResponse);
                    };
                    if request.capture_timing {
                        self.shared
                            .completions
                            .complete_timed(request.token, Ok(decoded.response));
                    } else {
                        self.shared
                            .completions
                            .complete(request.token, Ok(decoded.response));
                    }
                }
                Correlation::Tagged(request_id) => {
                    let request = pending
                        .iter()
                        .position(|pending| pending.token == request_id)
                        .and_then(|index| pending.remove(index));
                    // A false result is a timed-out, cancelled, duplicate, or
                    // otherwise late response and is intentionally ignored.
                    if request.is_some_and(|request| request.capture_timing) {
                        self.shared
                            .completions
                            .complete_timed(request_id, Ok(decoded.response));
                    } else {
                        self.shared
                            .completions
                            .complete(request_id, Ok(decoded.response));
                    }
                }
            }
        }
    }

    fn fail_pending(&self, pending: &mut VecDeque<Pending>, error: SessionError<P::Error>) {
        while let Some(request) = pending.pop_front() {
            if request.capture_timing {
                self.shared
                    .completions
                    .complete_timed(request.token, Err(error.clone()));
            } else {
                self.shared
                    .completions
                    .complete(request.token, Err(error.clone()));
            }
        }
    }

    fn fail_queued(&mut self, error: SessionError<P::Error>) {
        while let Ok(request) = self.requests.try_recv() {
            self.shared
                .completions
                .complete(request.token, Err(error.clone()));
        }
    }

    async fn wait_disconnected(&mut self, delay: Duration) -> bool {
        let sleep = time::sleep(delay);
        tokio::pin!(sleep);
        let mut shutdown = self.shared.shutdown.subscribe();
        loop {
            tokio::select! {
                biased;
                _ = closing(&mut shutdown) => return false,
                _ = &mut sleep => return true,
                request = self.requests.recv() => match request {
                    Some(request) => {
                        self.shared
                            .completions
                            .complete(request.token, Err(SessionError::Unavailable));
                    }
                    None => return false,
                }
            }
        }
    }
}

async fn closing(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow_and_update() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

fn session_error<E>(error: DriveError<E>, timeout: Duration) -> SessionError<E> {
    match error {
        DriveError::Io(error) => SessionError::Io(Arc::new(error)),
        DriveError::Protocol(error) => SessionError::Protocol(Arc::new(error)),
        DriveError::Timeout => SessionError::Timeout { timeout },
        DriveError::Closed => SessionError::Closed,
        DriveError::UnexpectedResponse => SessionError::UnexpectedResponse,
    }
}

fn far_future() -> Instant {
    Instant::now() + Duration::from_secs(365 * 24 * 60 * 60)
}

/// Spread connection-local maintenance across one interval. This is computed
/// once per connection and avoids a burst when DNS publishes many endpoints
/// together.
pub(super) fn maintenance_jitter(endpoint: std::net::SocketAddr) -> Duration {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

    let mut hash = FNV_OFFSET;
    let mut mix = |byte: u8| {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    };
    match endpoint.ip() {
        std::net::IpAddr::V4(ip) => {
            mix(4);
            for byte in ip.octets() {
                mix(byte);
            }
        }
        std::net::IpAddr::V6(ip) => {
            mix(6);
            for byte in ip.octets() {
                mix(byte);
            }
        }
    }
    for byte in endpoint.port().to_be_bytes() {
        mix(byte);
    }

    let interval_millis = RX_MAINTENANCE_INTERVAL.as_millis() as u64;
    Duration::from_millis(hash % interval_millis)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainOutcome {
    Drained,
    Full,
    Eof,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SocketRead {
    Response(DrainOutcome),
    IdleEof,
    IdleData,
}

async fn read_socket(
    reader: &mut ReadHalf<'_>,
    buffer: &mut RxBuffer,
    response_pending: bool,
) -> std::io::Result<SocketRead> {
    if response_pending {
        return drain_socket(reader, buffer).await.map(SocketRead::Response);
    }

    wait_idle_socket(reader).await
}

/// Keep an idle connection registered with the runtime reactor without
/// allocating the protocol receive ring. FIN/RST wakes this future immediately;
/// any payload is invalid because there is no request awaiting a response.
async fn wait_idle_socket(reader: &ReadHalf<'_>) -> std::io::Result<SocketRead> {
    let mut byte = [0_u8; 1];
    loop {
        reader.readable().await?;
        match reader.try_read(&mut byte) {
            Ok(0) => return Ok(SocketRead::IdleEof),
            Ok(_) => return Ok(SocketRead::IdleData),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
    }
}

/// Wait for one readable event, then consume everything currently queued by
/// the kernel. A full ring returns control to the protocol so a decoded length
/// prefix can reserve the final frame size before reading resumes.
async fn drain_socket(
    reader: &mut ReadHalf<'_>,
    buffer: &mut RxBuffer,
) -> std::io::Result<DrainOutcome> {
    buffer.prepare_read().map_err(invalid_data)?;
    if buffer.remaining_mut() == 0 {
        return Ok(DrainOutcome::Full);
    }

    let first = reader.read_buf(buffer).await?;
    if first == 0 {
        return Ok(DrainOutcome::Eof);
    }
    loop {
        if buffer.remaining_mut() == 0 {
            return Ok(DrainOutcome::Full);
        }
        match reader.try_read_buf(buffer) {
            Ok(0) => return Ok(DrainOutcome::Eof),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(DrainOutcome::Drained);
            }
            Err(error) => return Err(error),
        }
    }
}

fn invalid_data(error: impl std::error::Error + Send + Sync + 'static) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}

fn next_delay(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum)
}
