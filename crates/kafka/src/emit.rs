//! Message emitters: forward, backward and tailing reads of one topic over a group-less consumer.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use krafka::consumer::{Consumer, ConsumerRecord};
use tokio::sync::mpsc::Sender;

use crate::Result;
use crate::model::*;

const PREVIEW_BYTES: usize = 2048;
const POLL: Duration = Duration::from_millis(200);
/// A bounded scan gives up after this long without progress (e.g. a leaderless partition).
const STALL: Duration = Duration::from_secs(5);
/// Records per backward round when a filter is set.
const SCAN_CHUNK: usize = 500;
/// The most records a backward round holds at once, however long the page: a round is sorted in memory.
const ROUND_MAX: usize = 1000;

/// How long a read that just fetched `bytes` waits to stay at `rate` bytes per second.
fn delay(rate: u64, bytes: usize) -> Duration {
    Duration::from_secs_f64(bytes as f64 / rate.max(1) as f64)
}

/// A read's byte rate cap, and the receiver whose departure ends a wait early.
#[derive(Clone, Copy)]
pub(crate) struct Throttle<'a> {
    pub rate: u64,
    pub tx: &'a Sender<MessageEvent>,
}

impl Throttle<'_> {
    async fn pace(&self, records: &[ConsumerRecord]) {
        let bytes = records.iter().map(|r| r.key.as_ref().map_or(0, |b| b.len()) + r.value.as_ref().map_or(0, |b| b.len())).sum();
        tokio::select! {
            () = tokio::time::sleep(delay(self.rate, bytes)) => {}
            () = self.tx.closed() => {}
        }
    }
}

/// A partition's readable span and the resolved seek point within it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Span {
    pub start: i64,
    pub end: i64,
    pub at: i64,
}

/// partition -> offsets [from, to)
pub(crate) type Ranges = BTreeMap<i32, (i64, i64)>;

/// Cuts at a character boundary; true when something was cut.
fn cut(mut s: String, limit: usize) -> (String, bool) {
    if s.len() <= limit {
        return (s, false);
    }
    let mut n = limit;
    while !s.is_char_boundary(n) {
        n -= 1;
    }
    s.truncate(n);
    // What was decoded past the cut is given back, not kept behind a short text.
    s.shrink_to_fit();
    (s, true)
}

/// `limit` caps how many bytes of the key, value and each header value are kept.
fn message(r: ConsumerRecord, limit: usize, decode: &Decoders) -> Message {
    let preview = |b: &[u8]| String::from_utf8_lossy(&b[..b.len().min(limit)]).into_owned();
    let over = |b: Option<&[u8]>| b.is_some_and(|b| b.len() > limit);
    // A decoder sees the whole bytes, since a prefix of a structured format does not parse; its text is cut instead.
    // Returns (text, decoder rejected the bytes, something was cut).
    let render = |b: Option<&[u8]>, d: &Option<Decoder>| match (b, b.zip(d.as_ref()).map(|(b, d)| d(b, r.key.as_deref()))) {
        (_, Some(Some(s))) => {
            let (s, cut) = cut(s, limit);
            (Some(s), false, cut)
        }
        (b, failed) => (b.map(preview), failed.is_some(), over(b)),
    };
    let (key, key_failed, key_cut) = render(r.key.as_deref(), &decode.key);
    let (value, value_failed, value_cut) = render(r.value.as_deref(), &decode.value);
    Message {
        fallback: key_failed || value_failed,
        truncated: key_cut || value_cut || r.headers.iter().any(|(_, v)| over(v.as_deref())),
        partition: r.partition,
        offset: r.offset,
        timestamp: r.timestamp,
        key_size: r.key.as_ref().map_or(0, |b| b.len()),
        value_size: r.value.as_ref().map_or(0, |b| b.len()),
        key,
        value,
        headers: r.headers.into_iter().map(|(key, v)| Header { key, value: v.as_deref().map(preview) }).collect(),
    }
}

/// The whole record at one offset; `None` when it is gone (deleted, compacted) or was never there.
pub(crate) async fn one(consumer: &Consumer, topic: &str, partition: i32, offset: i64, decode: &Decoders) -> Result<Option<Message>> {
    consumer.assign(topic, vec![partition]).await?;
    let mut scan = Scan::start(consumer, topic, Ranges::from([(partition, (offset, offset.saturating_add(1)))]), None).await?;
    while let Some(records) = scan.next().await? {
        if let Some(r) = records.into_iter().next() {
            return Ok(Some(heavy(|| message(r, usize::MAX, decode)).await));
        }
    }
    Ok(None)
}

/// The timestamp of the first record in each range, `None` where there is none; partitions that stall are left out.
pub(crate) async fn first_timestamps(consumer: &Consumer, topic: &str, ranges: Ranges) -> Result<HashMap<i32, Option<i64>>> {
    let parts: Vec<i32> = ranges.keys().copied().collect();
    consumer.assign(topic, parts.clone()).await?;
    let mut scan = Scan::start(consumer, topic, ranges, None).await?;
    let mut first: HashMap<i32, Option<i64>> = HashMap::new();
    while let Some(records) = scan.next().await? {
        for r in records {
            if let Entry::Vacant(e) = first.entry(r.partition) {
                e.insert(Some(r.timestamp));
                scan.pending.remove(&r.partition);
                consumer.pause(topic, &[r.partition]).await;
            }
        }
    }
    for p in parts {
        if !scan.pending.contains(&p) {
            first.entry(p).or_insert(None);
        }
    }
    Ok(first)
}

/// Splits what is left of the page evenly over partitions that still have older records,
/// never asking for more than `want` in total so nothing fetched has to be dropped.
fn backward_round(upper: &BTreeMap<i32, i64>, spans: &BTreeMap<i32, Span>, want: usize) -> Ranges {
    let live: Vec<(i32, i64, i64)> = upper.iter().map(|(p, u)| (*p, spans[p].start, *u)).filter(|(_, start, u)| u > start).take(want).collect();
    let per = (want / live.len().max(1)).max(1) as i64;
    live.into_iter().map(|(p, start, u)| (p, (start.max(u - per), u))).collect()
}

/// Reads fixed offset ranges, then stops: the piece forward and backward share.
struct Scan<'a> {
    consumer: &'a Consumer,
    topic: &'a str,
    ranges: Ranges,
    pending: HashSet<i32>,
    throttle: Option<Throttle<'a>>,
    progress: Instant,
    stalled: bool,
}

impl<'a> Scan<'a> {
    /// Every range's partition must already be assigned.
    async fn start(consumer: &'a Consumer, topic: &'a str, ranges: Ranges, throttle: Option<Throttle<'a>>) -> Result<Self> {
        let ranges: Ranges = ranges.into_iter().filter(|(_, (from, to))| to > from).collect();
        for (p, (from, _)) in &ranges {
            consumer.seek(topic, *p, *from).await?;
        }
        let parts: Vec<i32> = ranges.keys().copied().collect();
        consumer.resume(topic, &parts).await;
        Ok(Self { consumer, topic, pending: parts.into_iter().collect(), ranges, throttle, progress: Instant::now(), stalled: false })
    }

    /// The next records in range (possibly none yet); `None` once every range is read or the scan stalls.
    async fn next(&mut self) -> Result<Option<Vec<ConsumerRecord>>> {
        if self.pending.is_empty() {
            return Ok(None);
        }
        if self.progress.elapsed() > STALL {
            self.stalled = true;
            return Ok(None);
        }
        let mut records = self.consumer.poll(POLL).await?;
        if let Some(t) = &self.throttle {
            t.pace(&records).await;
            // The wait is not a stall; a poll that brought nothing waited for nothing.
            if !records.is_empty() {
                self.progress = Instant::now();
            }
        }
        records.retain(|r| self.ranges.get(&r.partition).is_some_and(|(from, to)| (*from..*to).contains(&r.offset)));
        if !records.is_empty() {
            self.progress = Instant::now();
        }
        // Position, not last record offset: control records and compaction leave gaps.
        for p in self.pending.clone() {
            if self.consumer.position(self.topic, p).await.is_some_and(|pos| pos >= self.ranges[&p].1) {
                self.pending.remove(&p);
                self.consumer.pause(self.topic, &[p]).await;
                self.progress = Instant::now();
            }
        }
        Ok(Some(records))
    }
}

/// Filters and decoders are the caller's and run on the worker. All but one worker may be in them at once,
/// so however many reads there are, one is left for everything else.
static HEAVY: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(std::thread::available_parallelism().map_or(1, |n| n.get().saturating_sub(1).max(1))));

pub async fn heavy<T>(work: impl FnOnce() -> T) -> T {
    let _one = HEAVY.acquire().await;
    work()
}

/// And a read lets the others have its worker every few milliseconds.
struct Turn(Instant);

impl Turn {
    async fn give(&mut self) {
        if self.0.elapsed() > Duration::from_millis(5) {
            tokio::task::yield_now().await;
            self.0 = Instant::now();
        }
    }
}

fn passes(q: &MessageQuery, r: &ConsumerRecord) -> bool {
    q.filter.as_ref().is_none_or(|f| {
        f(&RecordView {
            partition: r.partition,
            offset: r.offset,
            timestamp: r.timestamp,
            key: r.key.as_deref(),
            value: r.value.as_deref(),
            headers: r.headers.iter().map(|(k, v)| (k.as_str(), v.as_deref())).collect(),
        })
    })
}

/// Runs one query to completion. Returns early, without error, when the receiver goes away.
/// `rate` caps the bytes per second fetched, when set.
pub(crate) async fn run(consumer: &Consumer, topic: &str, spans: BTreeMap<i32, Span>, q: &MessageQuery, rate: Option<u64>, tx: &Sender<MessageEvent>) -> Result<()> {
    let throttle = rate.map(|rate| Throttle { rate, tx });
    let parts: Vec<i32> = spans.keys().copied().collect();
    consumer.assign(topic, parts.clone()).await?;
    consumer.pause(topic, &parts).await;
    let mut cursor: BTreeMap<i32, i64> = spans.iter().map(|(p, s)| (*p, s.at)).collect();
    let mut left = q.limit.max(1);
    let mut partial = false;
    let mut scanned = 0u64;
    let preview = if q.full { usize::MAX } else { PREVIEW_BYTES };
    let mut turn = Turn(Instant::now());
    // False once the receiver is gone. Unfiltered reads have nothing to report between records.
    let alive = async |scanned: u64| match q.filter {
        Some(_) => tx.send(MessageEvent::Progress { scanned }).await.is_ok(),
        None => !tx.is_closed(),
    };

    match q.mode {
        Mode::Tailing => {
            for (p, s) in &spans {
                consumer.seek(topic, *p, s.at).await?;
            }
            consumer.resume(topic, &parts).await;
            while !tx.is_closed() {
                let records = consumer.poll(POLL).await?;
                if let Some(t) = &throttle {
                    t.pace(&records).await;
                }
                for r in records {
                    turn.give().await;
                    if heavy(|| passes(q, &r)).await && tx.send(MessageEvent::Message(heavy(|| message(r, preview, &q.decode)).await)).await.is_err() {
                        return Ok(());
                    }
                }
            }
            return Ok(());
        }
        Mode::Forward => {
            let mut scan = Scan::start(consumer, topic, spans.iter().map(|(p, s)| (*p, (s.at, s.end))).collect(), throttle).await?;
            'scan: while let Some(records) = scan.next().await? {
                let any = !records.is_empty();
                for r in records {
                    turn.give().await;
                    cursor.insert(r.partition, r.offset + 1);
                    scanned += 1;
                    if !heavy(|| passes(q, &r)).await {
                        continue;
                    }
                    if tx.send(MessageEvent::Message(heavy(|| message(r, preview, &q.decode)).await)).await.is_err() {
                        return Ok(());
                    }
                    left -= 1;
                    if left == 0 {
                        break 'scan;
                    }
                }
                if if any { !alive(scanned).await } else { tx.is_closed() } {
                    return Ok(());
                }
            }
            partial = scan.stalled;
            if left > 0 && !partial {
                cursor = spans.iter().map(|(p, s)| (*p, s.end)).collect();
            }
        }
        Mode::Backward => {
            while left > 0 && !partial {
                // A filter may reject most of a round, so read at least a chunk at a time.
                let want = if q.filter.is_some() { left.max(SCAN_CHUNK) } else { left }.min(ROUND_MAX);
                let ranges = backward_round(&cursor, &spans, want);
                if ranges.is_empty() {
                    break;
                }
                let mut scan = Scan::start(consumer, topic, ranges.clone(), throttle).await?;
                let mut batch = Vec::new();
                while let Some(records) = scan.next().await? {
                    batch.extend(records);
                    if tx.is_closed() {
                        return Ok(());
                    }
                }
                partial = scan.stalled;
                // A stalled partition keeps its cursor so the next page retries it.
                cursor.extend(ranges.iter().filter(|(p, _)| !scan.pending.contains(p)).map(|(p, (from, _))| (*p, *from)));
                batch.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then(b.offset.cmp(&a.offset)));
                let mut batch = batch.into_iter();
                for r in batch.by_ref() {
                    turn.give().await;
                    scanned += 1;
                    if !heavy(|| passes(q, &r)).await {
                        continue;
                    }
                    if tx.send(MessageEvent::Message(heavy(|| message(r, preview, &q.decode)).await)).await.is_err() {
                        return Ok(());
                    }
                    left -= 1;
                    if left == 0 {
                        break;
                    }
                }
                // What the page limit cut off stays unread: rewind those partitions to just above it.
                for r in batch {
                    cursor.entry(r.partition).and_modify(|c| *c = (*c).max(r.offset + 1));
                }
                if !alive(scanned).await {
                    return Ok(());
                }
            }
        }
    }

    let more = spans.iter().any(|(p, s)| if q.mode == Mode::Backward { cursor[p] > s.start } else { cursor[p] < s.end });
    let _ = tx.send(MessageEvent::Done(Done { cursor, more, partial, scanned })).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_text_keeps_no_room_for_what_was_cut() {
        let (s, was) = cut("é".repeat(1 << 20), 2047);
        assert!(was && s.len() == 2046 && s.capacity() < 4096);
    }

    fn spans(v: &[(i32, i64, i64)]) -> (BTreeMap<i32, i64>, BTreeMap<i32, Span>) {
        let s: BTreeMap<i32, Span> = v.iter().map(|(p, start, end)| (*p, Span { start: *start, end: *end, at: *end })).collect();
        (s.iter().map(|(p, s)| (*p, s.at)).collect(), s)
    }

    #[test]
    fn backward_round_splits_evenly_and_respects_start() {
        let (upper, s) = spans(&[(0, 0, 100), (1, 95, 100), (2, 7, 7)]);
        assert_eq!(backward_round(&upper, &s, 20), Ranges::from([(0, (90, 100)), (1, (95, 100))]));
    }

    #[test]
    fn backward_round_never_exceeds_want() {
        let (upper, s) = spans(&[(0, 0, 100), (1, 0, 100), (2, 0, 100)]);
        let total = |want| backward_round(&upper, &s, want).values().map(|(f, t)| t - f).sum::<i64>();
        assert_eq!(total(2), 2);
        assert_eq!(total(10), 9);
        assert_eq!(total(1), 1);
    }

    #[test]
    fn delay_is_bytes_over_rate() {
        assert_eq!(delay(1000, 500), Duration::from_millis(500));
        assert_eq!(delay(1000, 0), Duration::ZERO);
    }

    #[test]
    fn backward_round_is_empty_when_exhausted() {
        let (upper, s) = spans(&[(0, 5, 5)]);
        assert!(backward_round(&upper, &s, 10).is_empty());
    }
}
