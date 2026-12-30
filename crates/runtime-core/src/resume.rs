//! One ordered stream of lines, each delivered once, over connections that break.
//!
//! Both sides number what they send and keep it until the other side says it arrived. A new
//! connection starts by saying how far each side got, and what is missing is sent again. Neither
//! side's application sees the break: its stream stays open while the link is without a connection.
//!
//! What a side keeps is bounded. Past the bound the link ends, and so does the application's
//! stream; what was lost with it is recovered from the agent's own record, by resuming the session
//! on a new link.
//!
//! Lines on a connection:
//! `H <link|-> <received>` opens it (`-`: a new link), answered by `H <link> <received>` or `G` (no
//! such link); `D <seq> <line>` carries one line; `A <seq>` says everything up to `seq` arrived;
//! `C` ends the link.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::sync::{Notify, mpsc, watch};
use tokio_util::codec::{FramedRead, LinesCodec};

use crate::{AgentStream, MAX_MESSAGE_BYTES};

/// How much one side keeps for the other while it has not said it arrived.
pub const LINK_OUTBOX_BYTES: usize = 64 * 1024 * 1024;
/// How long the accepting side keeps a link that has no connection. Ending it lets go of its sessions and nothing
/// else; the other side opens a new link and resumes them.
pub const LINK_ABANDONED_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
/// How long the dialing side waits before it tries again.
pub const LINK_RETRY: Duration = Duration::from_secs(1);

const APP_BUFFER_BYTES: usize = 256 * 1024;

pub type LinkReader = Box<dyn AsyncRead + Send + Unpin>;
pub type LinkWriter = Box<dyn AsyncWrite + Send + Unpin>;
type Lines = FramedRead<LinkReader, LinesCodec>;

/// Opens one connection to the other side.
pub type LinkDial =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<(LinkReader, LinkWriter)>> + Send>> + Send + Sync>;

fn lines(reader: LinkReader) -> Lines {
    // A line of the largest message plus what the link puts in front of it.
    FramedRead::new(reader, LinesCodec::new_with_max_length(MAX_MESSAGE_BYTES + 64))
}

async fn write_line(writer: &mut LinkWriter, line: &str) -> io::Result<()> {
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
}

/// Writes a connection's lines apart from reading it: two sides that both have much to say would otherwise each
/// wait for the other to read. The connection closes when the sender is dropped or a write fails.
fn writing(mut writer: LinkWriter) -> mpsc::UnboundedSender<String> {
    let (lines, mut queued) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        while let Some(line) = queued.recv().await {
            if write_line(&mut writer, &line).await.is_err() {
                break;
            }
        }
    });
    lines
}

/// A connection whose opening lines were exchanged.
struct Transport {
    reader: Lines,
    writer: mpsc::UnboundedSender<String>,
    /// The last line of ours the other side had when the connection opened.
    peer_received: u64,
}

/// One side of a link: what the application wrote and the other side has not confirmed, and how
/// far the other side's lines got.
struct Side {
    outbox: VecDeque<(u64, String)>,
    outbox_bytes: usize,
    outbox_limit: usize,
    next_seq: u64,
    received: Arc<AtomicU64>,
}

impl Side {
    fn confirm(&mut self, seq: u64) {
        while self.outbox.front().is_some_and(|(sent, _)| *sent <= seq) {
            let (_, line) = self.outbox.pop_front().expect("front was just seen");
            self.outbox_bytes -= line.len();
        }
    }
}

/// Runs one side until the link ends: the application closed its stream, the other side ended the
/// link, more is kept than allowed, or nothing can bring a connection any more.
async fn run_side(
    app: DuplexStream, mut transports: mpsc::Receiver<Transport>, mut side: Side, lost: Arc<Notify>,
    connected: watch::Sender<bool>, mut stop: watch::Receiver<bool>, abandon_after: Option<Duration>,
) {
    let (app_read, mut app_write) = tokio::io::split(app);
    let mut app_lines = lines(Box::new(app_read));
    // The two halves of the connection the link has now, if it has one.
    let mut reader: Option<Lines> = None;
    let mut writer: Option<mpsc::UnboundedSender<String>> = None;
    // When a link without a connection is given up, on the side that gives links up.
    let mut abandoned_at = abandon_after.map(|after| tokio::time::Instant::now() + after);
    loop {
        // A connection that failed is dropped, and the dialing side is told to bring another.
        macro_rules! or_lost {
            ($result:expr) => {
                if $result.is_err() {
                    reader = None;
                    writer = None;
                    abandoned_at = abandon_after.map(|after| tokio::time::Instant::now() + after);
                    connected.send_replace(false);
                    lost.notify_one();
                }
            };
        }
        tokio::select! {
            line = app_lines.next() => {
                let Some(Ok(line)) = line else { break };
                let seq = side.next_seq;
                side.next_seq += 1;
                side.outbox_bytes += line.len();
                if side.outbox_bytes > side.outbox_limit {
                    log::error!("Runtime link: more than {} bytes wait for the other side; the link ends", side.outbox_limit);
                    break;
                }
                if let Some(current) = &writer {
                    or_lost!(current.send(format!("D {seq} {line}")));
                }
                side.outbox.push_back((seq, line));
            }
            next = transports.recv() => {
                let Some(next) = next else { break };
                side.confirm(next.peer_received);
                let resent = side.outbox.iter().try_for_each(|(seq, line)| next.writer.send(format!("D {seq} {line}")));
                reader = Some(next.reader);
                writer = Some(next.writer);
                connected.send_replace(true);
                or_lost!(resent);
            }
            frame = async { reader.as_mut().expect("guarded").next().await }, if reader.is_some() => {
                let Some(Ok(frame)) = frame else {
                    or_lost!(Err::<(), ()>(()));
                    continue;
                };
                let current = writer.as_ref().expect("a connection has both halves");
                let mut parts = frame.splitn(3, ' ');
                match (parts.next(), parts.next().and_then(|seq| seq.parse::<u64>().ok()), parts.next()) {
                    (Some("D"), Some(seq), Some(line)) => {
                        let received = side.received.load(Ordering::Acquire);
                        if seq == received + 1 {
                            if app_write.write_all(line.as_bytes()).await.is_err() || app_write.write_all(b"\n").await.is_err() {
                                break;
                            }
                            side.received.store(seq, Ordering::Release);
                        } else if seq > received + 1 {
                            // A connection delivers in order: a gap means it cannot be trusted.
                            or_lost!(Err::<(), ()>(()));
                            continue;
                        }
                        let received = side.received.load(Ordering::Acquire);
                        or_lost!(current.send(format!("A {received}")));
                    }
                    (Some("A"), Some(seq), None) => side.confirm(seq),
                    (Some("C" | "G"), None, None) => {
                        writer = None;
                        break;
                    }
                    _ => or_lost!(Err::<(), ()>(())),
                }
            }
            // The connection can no longer be written: reading it may never say so.
            _ = async { writer.as_ref().expect("guarded").closed().await }, if writer.is_some() => {
                or_lost!(Err::<(), ()>(()));
            }
            _ = stop.changed() => break,
            _ = async { tokio::time::sleep_until(abandoned_at.expect("guarded")).await },
                if writer.is_none() && abandoned_at.is_some() =>
            {
                log::warn!("Runtime link: no connection came back; the link ends");
                break;
            }
        }
    }
    if let Some(current) = writer {
        let _ = current.send("C".into());
    }
    connected.send_replace(false);
}

fn side(outbox_limit: usize) -> (Side, Arc<AtomicU64>) {
    let received = Arc::new(AtomicU64::new(0));
    let side =
        Side { outbox: VecDeque::new(), outbox_bytes: 0, outbox_limit, next_seq: 1, received: Arc::clone(&received) };
    (side, received)
}

/// The dialing side of a link, as an agent the Runtime can hold. The second value says whether the
/// link has a connection right now. The agent's output ends when the link does: the other side
/// ended it or no longer knows it, or `stop` was called.
pub fn dial_link(dial: LinkDial, retry: Duration, outbox_limit: usize) -> (AgentStream, watch::Receiver<bool>) {
    let (app, link) = tokio::io::duplex(APP_BUFFER_BYTES);
    let (transports, incoming) = mpsc::channel(1);
    let (side, received) = side(outbox_limit);
    let lost = Arc::new(Notify::new());
    lost.notify_one();
    let (connected, is_connected) = watch::channel(false);
    let (stop, stopped) = watch::channel(false);
    tokio::spawn(run_side(link, incoming, side, Arc::clone(&lost), connected, stopped, None));
    tokio::spawn(async move {
        let mut link_id = String::from("-");
        loop {
            tokio::select! {
                _ = lost.notified() => {}
                _ = transports.closed() => return,
            }
            let opened = loop {
                let attempt = async {
                    let (reader, mut writer) = dial().await?;
                    let mut reader = lines(reader);
                    write_line(&mut writer, &format!("H {link_id} {}", received.load(Ordering::Acquire))).await?;
                    let answer = reader.next().await.ok_or(io::ErrorKind::UnexpectedEof)?.map_err(io::Error::other)?;
                    Ok::<_, io::Error>((reader, writer, answer))
                };
                let attempt = tokio::select! {
                    attempt = attempt => attempt,
                    _ = transports.closed() => return,
                };
                match attempt {
                    Ok(opened) => break opened,
                    Err(error) => log::warn!("Runtime link: no connection yet: {error}"),
                }
                tokio::select! {
                    _ = tokio::time::sleep(retry) => {}
                    _ = transports.closed() => return,
                }
            };
            let (reader, writer, answer) = opened;
            let mut parts = answer.splitn(3, ' ');
            match (parts.next(), parts.next(), parts.next().and_then(|seq| seq.parse::<u64>().ok())) {
                (Some("H"), Some(link), Some(peer_received)) => {
                    link_id = link.to_string();
                    if transports.send(Transport { reader, writer: writing(writer), peer_received }).await.is_err() {
                        return;
                    }
                }
                // The other side no longer knows the link: dropping the sender ends this side too.
                _ => return,
            }
        }
    });
    let (output, input) = tokio::io::split(app);
    let stream = AgentStream {
        input: Box::new(input),
        output: Box::new(output),
        stop: Box::new(move || {
            stop.send_replace(true);
            Ok(())
        }),
        connected: Some(is_connected.clone()),
    };
    (stream, is_connected)
}

struct HostedLink {
    transports: mpsc::Sender<Transport>,
    received: Arc<AtomicU64>,
    connected: watch::Receiver<bool>,
    end: watch::Sender<bool>,
}

/// The accepting side: the links other machines opened here. A link outlives its connections and
/// belongs to the peer that opened it.
pub struct LinkHost {
    links: Mutex<HashMap<(String, u64), HostedLink>>,
    next_link: AtomicU64,
    outbox_limit: usize,
    abandon_after: Duration,
}

impl LinkHost {
    pub fn new(outbox_limit: usize, abandon_after: Duration) -> Arc<Self> {
        Arc::new(Self { links: Mutex::new(HashMap::new()), next_link: AtomicU64::new(1), outbox_limit, abandon_after })
    }

    /// The links of this peer that have not ended, by their id.
    pub fn links(&self, peer: &str) -> Vec<u64> {
        let links = self.links.lock().expect("links lock poisoned");
        links.keys().filter(|(owner, _)| owner == peer).map(|(_, link)| *link).collect()
    }

    /// Whether this link of the peer has a connection right now; `None` once the link has ended.
    pub fn is_connected(&self, peer: &str, link: u64) -> Option<bool> {
        let links = self.links.lock().expect("links lock poisoned");
        links.get(&(peer.to_string(), link)).map(|hosted| *hosted.connected.borrow())
    }

    /// Ends the links of this peer, as each one's own side: it hears of it on its connections, or the next time
    /// it brings one.
    pub fn end_of(&self, peer: &str) {
        for ((owner, _), hosted) in self.links.lock().expect("links lock poisoned").iter() {
            if owner == peer {
                hosted.end.send_replace(true);
            }
        }
    }

    /// Ends every link here, as each one's own side: the other sides hear of it on their connections, or the
    /// next time they bring one.
    pub fn end_all(&self) {
        for hosted in self.links.lock().expect("links lock poisoned").values() {
            hosted.end.send_replace(true);
        }
    }

    /// Take one connection from `peer`, who the caller has already made sure it is. A new link is
    /// handed to `open` as the stream the application speaks on, with the link's id and whether the link has a
    /// connection right now; a connection
    /// for a link this peer already has takes the place of that link's last one.
    pub async fn accept(
        self: &Arc<Self>, peer: &str, reader: LinkReader, mut writer: LinkWriter,
        open: impl FnOnce(u64, DuplexStream, watch::Receiver<bool>),
    ) -> io::Result<()> {
        let mut reader = lines(reader);
        let hello = reader.next().await.ok_or(io::ErrorKind::UnexpectedEof)?.map_err(io::Error::other)?;
        let mut parts = hello.splitn(3, ' ');
        let (Some("H"), Some(link), Some(peer_received)) =
            (parts.next(), parts.next(), parts.next().and_then(|seq| seq.parse::<u64>().ok()))
        else {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "the connection did not open a link"));
        };
        if link == "-" {
            let link = self.next_link.fetch_add(1, Ordering::Relaxed);
            let (app, stream) = tokio::io::duplex(APP_BUFFER_BYTES);
            let (transports, incoming) = mpsc::channel(1);
            let (side, received) = side(self.outbox_limit);
            let key = (peer.to_string(), link);
            let (connected, is_connected) = watch::channel(false);
            let (end, ended) = watch::channel(false);
            self.links
                .lock()
                .expect("links lock poisoned")
                .insert(key.clone(), HostedLink { transports, received, connected: is_connected.clone(), end });
            let host = Arc::clone(self);
            let abandon_after = Some(self.abandon_after);
            tokio::spawn(async move {
                run_side(stream, incoming, side, Arc::new(Notify::new()), connected, ended, abandon_after).await;
                host.links.lock().expect("links lock poisoned").remove(&key);
            });
            open(link, app, is_connected);
            return self.attach(peer, link, reader, writer, peer_received).await;
        }
        match link.parse::<u64>() {
            Ok(link) => self.attach(peer, link, reader, writer, peer_received).await,
            Err(_) => write_line(&mut writer, "G").await,
        }
    }

    async fn attach(
        &self, peer: &str, link: u64, reader: Lines, mut writer: LinkWriter, peer_received: u64,
    ) -> io::Result<()> {
        let hosted = {
            let links = self.links.lock().expect("links lock poisoned");
            links
                .get(&(peer.to_string(), link))
                .map(|hosted| (hosted.transports.clone(), hosted.received.load(Ordering::Acquire)))
        };
        let Some((transports, received)) = hosted else { return write_line(&mut writer, "G").await };
        write_line(&mut writer, &format!("H {link} {received}")).await?;
        // The link may have ended meanwhile; its dialing side finds out on the next connection.
        let _ = transports.send(Transport { reader, writer: writing(writer), peer_received }).await;
        Ok(())
    }
}

/// A network a test can cut: every dial goes through a relay that can be stopped.
#[cfg(test)]
pub(crate) mod network {
    use tokio::task::JoinHandle;

    use super::*;

    pub(crate) struct Network {
        pub(crate) host: Mutex<Arc<LinkHost>>,
        relays: Mutex<Vec<JoinHandle<()>>>,
        opened: mpsc::UnboundedSender<(u64, DuplexStream)>,
        down: watch::Sender<bool>,
    }

    impl Network {
        pub(crate) fn new(outbox_limit: usize) -> (Arc<Self>, mpsc::UnboundedReceiver<(u64, DuplexStream)>) {
            let (opened, links) = mpsc::unbounded_channel();
            let network = Self {
                host: Mutex::new(LinkHost::new(outbox_limit, LINK_ABANDONED_AFTER)),
                relays: Mutex::new(Vec::new()),
                opened,
                down: watch::channel(false).0,
            };
            (Arc::new(network), links)
        }

        pub(crate) fn dial(self: &Arc<Self>) -> LinkDial {
            let network = Arc::clone(self);
            Arc::new(move || {
                let network = Arc::clone(&network);
                Box::pin(async move {
                    if *network.down.borrow() {
                        return Err(io::ErrorKind::ConnectionRefused.into());
                    }
                    let (near, mut near_relay) = tokio::io::duplex(1024);
                    let (mut far_relay, far) = tokio::io::duplex(1024);
                    let relay = tokio::spawn(async move {
                        let _ = tokio::io::copy_bidirectional(&mut near_relay, &mut far_relay).await;
                    });
                    network.relays.lock().unwrap().push(relay);
                    let host = Arc::clone(&network.host.lock().unwrap());
                    let opened = network.opened.clone();
                    tokio::spawn(async move {
                        let (reader, writer) = tokio::io::split(far);
                        let _ = host
                            .accept("peer", Box::new(reader), Box::new(writer), |link, stream, _| {
                                opened.send((link, stream)).unwrap();
                            })
                            .await;
                    });
                    let (reader, writer) = tokio::io::split(near);
                    Ok((Box::new(reader) as LinkReader, Box::new(writer) as LinkWriter))
                })
            })
        }

        /// Break every connection there is. With `down`, no new one comes until `up`.
        pub(crate) fn cut(&self, down: bool) {
            self.down.send_replace(down);
            for relay in self.relays.lock().unwrap().drain(..) {
                relay.abort();
            }
        }

        pub(crate) fn up(&self) {
            self.down.send_replace(false);
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    use super::network::Network;
    use super::*;

    async fn say(stream: &mut (impl AsyncWrite + Unpin), range: std::ops::Range<u32>, who: &str) {
        for number in range {
            stream.write_all(format!("{who} {number}\n").as_bytes()).await.unwrap();
        }
    }

    async fn hear(lines: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>, count: usize) -> Vec<String> {
        let mut heard = Vec::new();
        while heard.len() < count {
            let line = tokio::time::timeout(Duration::from_secs(10), lines.next_line()).await.expect("a line in time");
            heard.push(line.unwrap().expect("the stream is open"));
        }
        heard
    }

    fn expected(range: std::ops::Range<u32>, who: &str) -> Vec<String> {
        range.map(|number| format!("{who} {number}")).collect()
    }

    // Lines written while the network is down, or cut mid-flight, arrive once and in order, both ways.
    #[tokio::test]
    async fn lines_cross_broken_connections_once_and_in_order() {
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let (near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (mut near_in, mut near_out) = (near.input, BufReader::new(near.output).lines());
        say(&mut near_in, 0..100, "near").await;
        let (link, far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        let (far_out, mut far_in) = tokio::io::split(far);
        let mut far_out = BufReader::new(far_out).lines();
        say(&mut far_in, 0..100, "far").await;
        assert_eq!(hear(&mut far_out, 100).await, expected(0..100, "near"));
        assert_eq!(hear(&mut near_out, 100).await, expected(0..100, "far"));

        // Down: both sides go on writing into nothing.
        network.cut(true);
        connected.wait_for(|connected| !connected).await.unwrap();
        say(&mut near_in, 100..300, "near").await;
        say(&mut far_in, 100..300, "far").await;
        network.up();
        assert_eq!(hear(&mut far_out, 200).await, expected(100..300, "near"));
        assert_eq!(hear(&mut near_out, 200).await, expected(100..300, "far"));

        // Cut again and again while lines are in flight.
        let writing = tokio::spawn(async move {
            say(&mut near_in, 300..2000, "near").await;
            say(&mut far_in, 300..2000, "far").await;
            (near_in, far_in)
        });
        let mut heard_far = Vec::new();
        let mut heard_near = Vec::new();
        while heard_far.len() < 1700 || heard_near.len() < 1700 {
            if heard_far.len() < 1700 {
                heard_far.extend(hear(&mut far_out, 100).await);
            }
            if heard_near.len() < 1700 {
                heard_near.extend(hear(&mut near_out, 100).await);
            }
            network.cut(false);
        }
        assert_eq!(heard_far, expected(300..2000, "near"));
        assert_eq!(heard_near, expected(300..2000, "far"));
        writing.await.unwrap();
        // One link all along: every connection after the first took the link's place, none opened another.
        assert_eq!(network.host.lock().unwrap().links("peer"), vec![link]);
        assert!(links.try_recv().is_err());
    }

    // The accepting side lost its links (it restarted): the dialing side's stream ends instead of waiting forever.
    #[tokio::test]
    async fn a_link_the_other_side_no_longer_knows_ends() {
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let (mut near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (_, far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        connected.wait_for(|connected| *connected).await.unwrap();

        *network.host.lock().unwrap() = LinkHost::new(LINK_OUTBOX_BYTES, LINK_ABANDONED_AFTER);
        network.cut(false);
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(10), near.output.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the stream ends").unwrap(), 0);
        drop(far);
    }

    // The dialing side stops: the accepting side's application sees its stream end, and the link is gone.
    #[tokio::test]
    async fn stopping_the_dialing_side_ends_the_link_on_the_other() {
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let (near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (_, mut far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        connected.wait_for(|connected| *connected).await.unwrap();

        (near.stop)().unwrap();
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(10), far.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the stream ends").unwrap(), 0);
        drop(far);
        let host = Arc::clone(&network.host.lock().unwrap());
        while !host.links("peer").is_empty() {
            tokio::task::yield_now().await;
        }
    }

    // No connection comes back: the accepting side gives the link up, and its application sees the stream end.
    #[tokio::test]
    async fn a_link_left_without_a_connection_is_given_up() {
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        *network.host.lock().unwrap() = LinkHost::new(LINK_OUTBOX_BYTES, Duration::from_millis(50));
        let (near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (_, mut far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        connected.wait_for(|connected| *connected).await.unwrap();
        // With a connection the link stays, however long.
        let mut rest = Vec::new();
        let early = tokio::time::timeout(Duration::from_millis(200), far.read_to_end(&mut rest)).await;
        assert!(early.is_err(), "the link ended while it had a connection");

        network.cut(true);
        let read = tokio::time::timeout(Duration::from_secs(10), far.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the stream ends").unwrap(), 0);
        drop(near);
    }

    // The accepting side stops taking part: both applications see their streams end, and the link is gone.
    #[tokio::test]
    async fn the_accepting_side_ends_every_link() {
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let (mut near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (link, mut far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        connected.wait_for(|connected| *connected).await.unwrap();
        let host = Arc::clone(&network.host.lock().unwrap());
        assert_eq!(host.links("peer"), vec![link]);

        host.end_all();
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(10), far.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the accepting stream ends").unwrap(), 0);
        let read = tokio::time::timeout(Duration::from_secs(10), near.output.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the dialing stream ends").unwrap(), 0);
        while !host.links("peer").is_empty() {
            tokio::task::yield_now().await;
        }
    }

    // More waits for the other side than a side may keep: the link ends rather than grow without bound.
    #[tokio::test]
    async fn a_link_that_would_keep_too_much_ends() {
        let (network, mut links) = Network::new(1024);
        let (near, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        let (_, mut far) = tokio::time::timeout(Duration::from_secs(10), links.recv()).await.unwrap().unwrap();
        connected.wait_for(|connected| *connected).await.unwrap();
        network.cut(true);
        connected.wait_for(|connected| !connected).await.unwrap();

        let line = "x".repeat(600);
        far.write_all(format!("{line}\n{line}\n").as_bytes()).await.unwrap();
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(10), far.read_to_end(&mut rest)).await;
        assert_eq!(read.expect("the stream ends").unwrap(), 0);
        drop(near);
    }
}
