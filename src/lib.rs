/*! A simple prometheus-compatible metrics framework

A metric is a named `f64` value which can be set or incremented using the
supplied macros.  There is a global set of metrics which is shared by all
threads.  An HTTP server runs in its own thread and reports the current
values of all metrics.  Metrics appear in the output after being updated
for the first time.  Metrics which have never been updated are considered
to be implicitly zero.

```
use prom_simple::*;
std::thread::spawn(|| run_http_server(1234));
// curl localhost:1234 => ""
inc!(foobar, 12.3);
// curl localhost:1234 => "foobar 12.3"
inc!(foobar, 0.7);
// curl localhost:1234 => "foobar 20"
```

The HTTP server is extremely dumb and can only handle one client at a time,
but typically that doesn't matter.  The `set()` and `inc()` functions,
on the other hand, are fast: on my machine a single call takes around 30ns.

When I say that this library is "simple", I'm describing the API, but also
the code.  The whole thing is less than 50 sloc and doesn't do anything too
fancy - take a look.
*/

use crossbeam_channel::{Receiver, Sender};
use lazy_static::*;
use mio::*;
use std::collections::BTreeMap;
use std::fmt;
use std::io::prelude::*;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

lazy_static! {
    /// The global update channel.
    static ref CHAN: (Sender<Op>, Receiver<Op>) = crossbeam_channel::unbounded();
}

type Label = (&'static str, String);

/// Set the given metric to the specified value.
pub fn set(name: &'static str, labels: Vec<Label>, x: f64) {
    CHAN.0.send((name, labels, Action::Set(x))).unwrap();
}

/// Increment the given metric by the specified amount.
pub fn inc(name: &'static str, labels: Vec<Label>, x: f64) {
    CHAN.0.send((name, labels, Action::Inc(x))).unwrap();
}

#[macro_export]
macro_rules! set {
    ($name:expr; $x:expr) => {
        prom_simple::set($name, vec![], $x);
    };
    ($name:expr; $($key:expr, $val:expr,)*; $x:expr) => {
        prom_simple::set($name, vec![$(($key, $val.to_string()))*], $x);
    };
}

#[macro_export]
macro_rules! inc {
    ($name:expr; $x:expr) => {
        prom_simple::inc($name, vec![], $x);
    };
    ($name:expr; $($key:expr, $val:expr,)*; $x:expr) => {
        prom_simple::inc($name, vec![$(($key, $val.to_string()))*], $x);
    };
}

/// How often the metrics-serving thread should wake up to drain the update
/// channel when there are no new HTTP connections.
const TIMEOUT: Duration = Duration::from_secs(1);

/// Operations which regular threads can send to the metrics-serving thread.
type Op = (
    &'static str, /*name*/
    Vec<Label>,   /*labels*/
    Action,
);
enum Action {
    Inc(f64),
    Set(f64),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Metric(&'static str, Vec<Label>);
impl Metric {
    fn new(name: &'static str, mut labels: Vec<Label>) -> Metric {
        labels.sort();
        Metric(name, labels)
    }
}
impl fmt::Display for Metric {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.0)?;
        if !self.1.is_empty() {
            f.write_str("{")?;
        }
        for (k, v) in &self.1 {
            f.write_str(k)?;
            f.write_str("=")?;
            f.write_str(v)?;
        }
        if !self.1.is_empty() {
            f.write_str("}")?;
        }
        Ok(())
    }
}

/// Run a metrics server on the given port.  This function doesn't return.
///
/// Run this function!  If you never spawn a metrics-serving thread, `inc()`
/// and `set()` will leak memory and get slower over time.
///
/// Only run this function once!  If you _do_ run it twice (with different
/// port numbers), it won't panic or anything, but the metrics served on
/// both ports will be totally messed up.
pub fn run_http_server(port: u16) -> Result<(), std::io::Error> {
    // This thread stores the current value of all the metrics in a map.
    // (We use a BTreeMap so that we can render the metrics in lexicographic
    // order.)  The labels must be sorted.
    let mut metrics = BTreeMap::<Metric, f64>::default();

    // We're going to bind a socket and listen for incoming connections from
    // HTTP clients.  When we get a connection, we'll:
    //
    // 1. drain any updates from the channel and apply them to the local
    //    metrics map; and then
    // 2. render the map to prometheus exposition format and send it to
    //    the client.
    //
    // However, we want to ensure that the channel is regularly drained, even
    // when there are no new connections coming in.  (Otherwise, we'd have
    // a memory leak and - worse - the metric write latency would suffer.)
    // Therefore we need to be able to set a timeout while we wait.  We do
    // this by 'select()`ing the socket until it becomes readable, or a
    // timeout occurs.  (Hence the 'mio' stuff.)
    let sock = net::TcpListener::bind(&SocketAddr::from((Ipv4Addr::LOCALHOST, port)))?;
    let poll = Poll::new()?;
    poll.register(&sock, Token(0), Ready::readable(), PollOpt::edge())?;
    // This is the world's simplest HTTP implementation.  It totally ignores
    // the request, and sends a response with no headers or anything.
    let mut events = Events::with_capacity(64);
    let mut buf = [0; 1024];
    loop {
        poll.poll(&mut events, Some(TIMEOUT))?;
        // No point reading `events` - there's only one thing it could be.
        events.clear();
        for (name, labels, action) in CHAN.1.try_iter() {
            let metric = Metric::new(name, labels);
            match action {
                Action::Inc(x) => *metrics.entry(metric).or_insert(0.0) += x,
                Action::Set(x) => *metrics.entry(metric).or_insert(0.0) = x,
            }
        }
        while let Ok((mut conn, _)) = sock.accept_std() {
            // We don't care about the request, but some HTTP clients get
            // upset if you don't at least read it.  Unfortunate.
            let _ = conn.read(&mut buf).unwrap();
            writeln!(conn, "HTTP/1.1 200 OK\r\n").unwrap();
            for (metric, val) in &metrics {
                writeln!(conn, "{} {}", metric, val).unwrap();
            }
        }
    }
}
