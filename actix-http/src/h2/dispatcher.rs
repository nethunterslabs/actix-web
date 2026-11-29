use std::{
    cell::{Cell, RefCell},
    cmp,
    error::Error as StdError,
    future::Future,
    marker::PhantomData,
    net,
    pin::{pin, Pin},
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use actix_codec::{AsyncRead, AsyncWrite};
use actix_service::Service;
use actix_utils::future::poll_fn;
use bytes::{Bytes, BytesMut};
use futures_core::ready;
use h2::{
    server::{Connection, SendResponse},
    Ping, PingPong, Reason,
};
use pin_project_lite::pin_project;
use tokio::time::{sleep, Sleep};

use crate::{
    body::{BodySize, BoxBody, MessageBody},
    config::{GracefulShutdownFuture, ServiceConfig},
    header::{
        HeaderName, HeaderValue, CONNECTION, CONTENT_LENGTH, DATE, TRANSFER_ENCODING, UPGRADE,
    },
    service::HttpFlow,
    Extensions, Method, OnConnectData, Payload, Request, Response, ResponseHead,
};

const CHUNK_SIZE: usize = 16_384;

pin_project! {
    /// Dispatcher for HTTP/2 protocol.
    pub struct Dispatcher<T, S, B, X, U> {
        flow: Rc<HttpFlow<S, X, U>>,
        connection: Connection<T, Bytes>,
        conn_data: Option<Rc<Extensions>>,
        config: ServiceConfig,
        peer_addr: Option<net::SocketAddr>,
        first_head_timer: Option<Pin<Box<Sleep>>>,
        ping_pong: Option<H2PingPong>,
        idle: Option<H2Idle>,
        hard_close: Option<H2Idle>,
        graceful_shutdown: Option<GracefulShutdownFuture>,
        _phantom: PhantomData<B>
    }
}

impl<T, S, B, X, U> Dispatcher<T, S, B, X, U>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    pub(crate) fn new(
        mut conn: Connection<T, Bytes>,
        flow: Rc<HttpFlow<S, X, U>>,
        config: ServiceConfig,
        peer_addr: Option<net::SocketAddr>,
        conn_data: OnConnectData,
        first_head_timer: Option<Pin<Box<Sleep>>>,
    ) -> Self {
        let ping_pong = config.keep_alive().duration().map(|dur| H2PingPong {
            timer: Box::pin(sleep(dur)),
            in_flight: false,
            ping_pong: conn.ping_pong().unwrap(),
        });

        let idle = config.keep_alive().duration().map(|dur| H2Idle {
            streams: Rc::new(OpenStreams::default()),
            timer: Box::pin(sleep(dur)),
            armed: false,
            dur,
        });

        let graceful_shutdown = config.graceful_shutdown();

        Self {
            flow,
            config,
            peer_addr,
            connection: conn,
            conn_data: conn_data.0.map(Rc::new),
            first_head_timer,
            ping_pong,
            idle,
            hard_close: None,
            graceful_shutdown,
            _phantom: PhantomData,
        }
    }

    /// Starts a graceful shutdown when the server shutdown signal is ready.
    fn poll_shutdown(&mut self, cx: &mut Context<'_>) {
        let shutdown = self
            .graceful_shutdown
            .as_mut()
            .is_some_and(|signal| signal.as_mut().poll(cx).is_ready());

        if shutdown {
            self.graceful_shutdown = None;

            // Sends GOAWAY, then a second GOAWAY with the last processed stream ID after a PING
            // round trip. `poll_accept` keeps driving in-flight streams and returns `None` once
            // they have all finished.
            self.connection.graceful_shutdown();
        }
    }
}

/// Closes a connection that has had no open stream for the keep-alive duration.
///
/// PINGs only prove the peer is alive, so a peer that answers them would otherwise hold a
/// connection with no streams for ever. HTTP/1.1 closes such a connection after its keep-alive;
/// this gives HTTP/2 the same bound.
struct H2Idle {
    /// Streams whose request is being handled, shared with their tasks.
    streams: Rc<OpenStreams>,

    /// Fires when the connection has been idle for `dur`.
    timer: Pin<Box<Sleep>>,

    /// True while `timer` counts an idle period that has started.
    armed: bool,

    dur: Duration,
}

impl H2Idle {
    /// Returns true once the connection has had no open stream for `dur`.
    fn poll_idle(&mut self, now: std::time::Instant, cx: &mut Context<'_>) -> bool {
        if self.streams.open.get() > 0 {
            self.armed = false;
            // woken by the last stream to finish, so the idle period starts then.
            *self.streams.waker.borrow_mut() = Some(cx.waker().clone());
            return false;
        }

        if !self.armed {
            self.timer.as_mut().reset((now + self.dur).into());
            self.armed = true;
        }

        self.timer.as_mut().poll(cx).is_ready()
    }
}

#[derive(Default)]
struct OpenStreams {
    open: Cell<usize>,
    waker: RefCell<Option<Waker>>,
}

/// Counts one stream as open for as long as it lives.
struct OpenStream(Rc<OpenStreams>);

impl OpenStream {
    fn new(streams: &Rc<OpenStreams>) -> Self {
        streams.open.set(streams.open.get() + 1);
        Self(Rc::clone(streams))
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        let open = self.0.open.get() - 1;
        self.0.open.set(open);

        if open == 0 {
            if let Some(waker) = self.0.waker.borrow_mut().take() {
                waker.wake();
            }
        }
    }
}

struct H2PingPong {
    /// Handle to send ping frames from the peer.
    ping_pong: PingPong,

    /// True when a ping has been sent and is waiting for a reply.
    in_flight: bool,

    /// Timeout for pong response.
    timer: Pin<Box<Sleep>>,
}

impl<T, S, B, X, U> Future for Dispatcher<T, S, B, X, U>
where
    T: AsyncRead + AsyncWrite + Unpin,

    S: Service<Request>,
    S::Error: Into<Response<BoxBody>>,
    S::Future: 'static,
    S::Response: Into<Response<B>>,

    B: MessageBody,
{
    type Output = Result<(), crate::error::DispatchError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        this.poll_shutdown(cx);

        loop {
            match Pin::new(&mut this.connection).poll_accept(cx)? {
                Poll::Ready(Some((req, tx))) => {
                    this.first_head_timer = None;

                    let (parts, body) = req.into_parts();
                    let (payload, drain) = crate::h2::Payload::with_drain(body);
                    let pl = Payload::H2 { payload };
                    let mut req = Request::with_payload(pl);
                    let head_req = parts.method == Method::HEAD;

                    let head = req.head_mut();
                    head.uri = parts.uri;
                    head.method = parts.method;
                    head.version = parts.version;
                    head.headers = parts.headers.into();
                    head.peer_addr = this.peer_addr;

                    req.conn_data.clone_from(&this.conn_data);

                    let fut = this.flow.service.call(req);
                    let config = this.config.clone();
                    let open = this
                        .idle
                        .as_ref()
                        .or(this.hard_close.as_ref())
                        .map(|idle| OpenStream::new(&idle.streams));

                    // multiplex request handling with spawn task
                    tokio::task::spawn_local(async move {
                        let _open = open;

                        // resolve service call and send response.
                        let respond = async move {
                            match fut.await {
                                Ok(res) => handle_response(res.into(), tx, config, head_req).await,
                                Err(err) => {
                                    let res: Response<BoxBody> = err.into();
                                    handle_response(res, tx, config, head_req).await
                                }
                            }
                        };

                        // drain the request body alongside, so empty DATA frames do not queue
                        // while the handler is not reading it (RUSTSEC-2026-0258)
                        let mut respond = pin!(respond);
                        let mut drain = Some(drain);
                        let res = poll_fn(|cx| {
                            if let Some(pending) = drain.as_mut() {
                                if Pin::new(pending).poll(cx).is_ready() {
                                    drain = None;
                                }
                            }
                            respond.as_mut().poll(cx)
                        })
                        .await;

                        // log error.
                        if let Err(err) = res {
                            match err {
                                DispatchError::SendResponse(err) => {
                                    tracing::trace!("Error sending response: {err:?}");
                                }
                                DispatchError::SendData(err) => {
                                    tracing::warn!("Send data error: {err:?}");
                                }
                                DispatchError::SendStalled(stall) => {
                                    tracing::debug!(
                                        "Stream reset: no flow-control window for {stall:?}"
                                    );
                                }
                                DispatchError::ResponseBody(err) => {
                                    tracing::error!("Response payload stream error: {err:?}");
                                }
                            }
                        }
                    });
                }
                Poll::Ready(None) => return Poll::Ready(Ok(())),

                Poll::Pending
                    if this
                        .hard_close
                        .as_mut()
                        .is_some_and(|close| close.poll_idle(this.config.now(), cx)) =>
                {
                    // The idle close's GOAWAY went out a keep-alive ago, no stream has been open
                    // since, and the graceful close has not finished, so the peer has not
                    // completed it. Close without waiting for it: send GOAWAY(NO_ERROR) if the
                    // socket takes it, then drop the connection either way.
                    this.connection.abrupt_shutdown(Reason::NO_ERROR);
                    let _ = Pin::new(&mut this.connection).poll_accept(cx);
                    return Poll::Ready(Ok(()));
                }

                Poll::Pending
                    if this
                        .idle
                        .as_mut()
                        .is_some_and(|idle| idle.poll_idle(this.config.now(), cx)) =>
                {
                    // Same path as server shutdown: GOAWAY, and `poll_accept` returns `None`
                    // once the PING round trip is done and no stream is left.
                    this.connection.graceful_shutdown();

                    // A peer that never completes that close is closed one keep-alive later,
                    // whatever h2 does with the shutdown PING meanwhile (hisn #4284). A stream
                    // accepted in the GOAWAY's round trip was promised service (RFC 9113 section
                    // 6.8), so while one is open the hard close waits, and its keep-alive then
                    // counts from the last stream's end, as the idle close's does (hisn #5056).
                    if let Some(mut idle) = this.idle.take() {
                        idle.timer
                            .as_mut()
                            .reset((this.config.now() + idle.dur).into());
                        idle.armed = true;
                        this.hard_close = Some(idle);
                    }
                }

                Poll::Pending => {
                    if let Some(timer) = &mut this.first_head_timer {
                        if timer.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(Err(
                                crate::error::DispatchError::SlowRequestTimeout,
                            ));
                        }
                    }

                    match this.ping_pong.as_mut() {
                        Some(ping_pong) => loop {
                            if ping_pong.in_flight {
                                // When there is an in-flight ping-pong, poll pong and keep-alive
                                // timer. On successful pong received, update keep-alive timer to
                                // determine the next timing of ping pong.
                                match ping_pong.ping_pong.poll_pong(cx)? {
                                    Poll::Ready(_) => {
                                        ping_pong.in_flight = false;

                                        let dead_line = this.config.keep_alive_deadline().unwrap();
                                        ping_pong.timer.as_mut().reset(dead_line.into());
                                    }
                                    Poll::Pending => {
                                        return ping_pong.timer.as_mut().poll(cx).map(|_| Ok(()));
                                    }
                                }
                            } else {
                                // When there is no in-flight ping-pong, keep-alive timer is used to
                                // wait for next timing of ping-pong. Therefore, at this point it serves
                                // as an interval instead.
                                ready!(ping_pong.timer.as_mut().poll(cx));

                                ping_pong.ping_pong.send_ping(Ping::opaque())?;

                                let dead_line = this.config.keep_alive_deadline().unwrap();
                                ping_pong.timer.as_mut().reset(dead_line.into());

                                ping_pong.in_flight = true;
                            }
                        },
                        None => return Poll::Pending,
                    }
                }
            }
        }
    }
}

enum DispatchError {
    SendResponse(h2::Error),
    SendData(h2::Error),
    SendStalled(Duration),
    ResponseBody(Box<dyn StdError>),
}

async fn handle_response<B>(
    res: Response<B>,
    mut tx: SendResponse<Bytes>,
    config: ServiceConfig,
    head_req: bool,
) -> Result<(), DispatchError>
where
    B: MessageBody,
{
    let (res, body) = res.replace_body(());

    // prepare response.
    let stall = config.h2_send_stall_timeout();
    let mut size = body.size();
    let res = prepare_response(config, res.head(), &mut size);
    let eof_or_head = size.is_eof() || head_req;

    // send response head and return on eof.
    let mut stream = tx
        .send_response(res, eof_or_head)
        .map_err(DispatchError::SendResponse)?;

    if eof_or_head {
        return Ok(());
    }

    let mut body = pin!(body);

    // The stall timeout is a credit of window-blocked time, not a timer per wait: it drains only
    // while the stream waits for window and refills only after a further CHUNK_SIZE bytes have
    // gone out. h2 wakes `poll_capacity` on any window increase, so a per-wait timer restarted
    // on a one-byte WINDOW_UPDATE just inside it and held the stream for as many waits as the
    // body has bytes. Time spent waiting on `body` does not count.
    let mut credit = stall;
    let mut sent_since_refill = 0;

    // poll response body and send chunks to client
    while let Some(res) = poll_fn(|cx| body.as_mut().poll_next(cx)).await {
        let mut chunk = res.map_err(|err| DispatchError::ResponseBody(err.into()))?;

        'send: loop {
            let chunk_size = cmp::min(chunk.len(), CHUNK_SIZE);

            // reserve enough space and wait for stream ready.
            stream.reserve_capacity(chunk_size);

            // A peer that keeps its window shut, or opens it a byte at a time, would hold the
            // stream, and with it the connection: reset the stream once its credit is spent.
            let capacity = poll_fn(|cx| stream.poll_capacity(cx));
            let capacity = match (stall, credit) {
                (Some(stall), Some(left)) => {
                    let waited = tokio::time::Instant::now();
                    match tokio::time::timeout(left, capacity).await {
                        Ok(capacity) => {
                            credit = Some(left.saturating_sub(waited.elapsed()));
                            capacity
                        }
                        Err(_) => {
                            stream.send_reset(Reason::CANCEL);
                            return Err(DispatchError::SendStalled(stall));
                        }
                    }
                }
                _ => capacity.await,
            };

            match capacity {
                // No capacity left. drop body and return.
                None => return Ok(()),

                Some(Err(err)) => return Err(DispatchError::SendData(err)),

                Some(Ok(cap)) => {
                    // split chunk to writeable size and send to client
                    let len = chunk.len();
                    let bytes = chunk.split_to(cmp::min(len, cap));

                    sent_since_refill += bytes.len();
                    stream
                        .send_data(bytes, false)
                        .map_err(DispatchError::SendData)?;

                    if sent_since_refill >= CHUNK_SIZE {
                        sent_since_refill = 0;
                        credit = stall;
                    }

                    // Current chuck completely sent. break send loop and poll next one.
                    if chunk.is_empty() {
                        break 'send;
                    }
                }
            }
        }
    }

    // response body streaming finished. send end of stream and return.
    stream
        .send_data(Bytes::new(), true)
        .map_err(DispatchError::SendData)?;

    Ok(())
}

fn prepare_response(
    config: ServiceConfig,
    head: &ResponseHead,
    size: &mut BodySize,
) -> http::Response<()> {
    let mut has_date = false;
    let mut skip_len = size != &BodySize::Stream;

    let mut res = http::Response::new(());
    *res.status_mut() = head.status;
    *res.version_mut() = http::Version::HTTP_2;

    // Content length
    match head.status {
        http::StatusCode::NO_CONTENT
        | http::StatusCode::CONTINUE
        | http::StatusCode::PROCESSING => *size = BodySize::None,
        http::StatusCode::SWITCHING_PROTOCOLS => {
            skip_len = true;
            *size = BodySize::Stream;
        }
        _ => {}
    }

    match size {
        BodySize::None | BodySize::Stream => {}

        BodySize::Sized(0) => {
            #[allow(clippy::declare_interior_mutable_const)]
            const HV_ZERO: HeaderValue = HeaderValue::from_static("0");
            res.headers_mut().insert(CONTENT_LENGTH, HV_ZERO);
        }

        BodySize::Sized(len) => {
            let mut buf = itoa::Buffer::new();

            res.headers_mut().insert(
                CONTENT_LENGTH,
                HeaderValue::from_str(buf.format(*len)).unwrap(),
            );
        }
    };

    // copy headers
    for (key, value) in head.headers.iter() {
        match key {
            // omit HTTP/1.x only headers according to:
            // https://www.rfc-editor.org/info/rfc7540/#section-8.1.2.2
            &CONNECTION | &TRANSFER_ENCODING | &UPGRADE => continue,

            &CONTENT_LENGTH if skip_len => continue,
            &DATE => has_date = true,

            // omit HTTP/1.x only headers according to:
            // https://www.rfc-editor.org/info/rfc7540/#section-8.1.2.2
            hdr if hdr == HeaderName::from_static("keep-alive")
                || hdr == HeaderName::from_static("proxy-connection") =>
            {
                continue
            }

            _ => {}
        }

        res.headers_mut().append(key, value.clone());
    }

    // set date header
    if !has_date {
        let mut bytes = BytesMut::with_capacity(29);
        config.write_date_header_value(&mut bytes);
        res.headers_mut().insert(
            DATE,
            // SAFETY: serialized date-times are known ASCII strings
            unsafe { HeaderValue::from_maybe_shared_unchecked(bytes.freeze()) },
        );
    }

    res
}
