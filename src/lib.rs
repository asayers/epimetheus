/*! A simple prometheus-compatible metrics framework

A metric is a named `f64` value which can be set or incremented using the
supplied macros.  There is a global set of metrics which is shared by all
threads.  An HTTP server runs in its own thread and reports the current
values of all metrics.  Metrics appear in the output after being updated
for the first time.  Metrics which have never been updated are considered
to be implicitly zero.

```
use prom::*;

// Update metrics using the supplied macros
metric_add!(foobar; 12.3);
metric_add!(foobar; 0.7);

// Start a server thread to view the results
std::thread::spawn(|| run_http_server(1234));
// $ curl localhost:1234
// foobar 20
```

Metrics can also have labels.  (Note however that modifying a labelled metric
requires allocation and is quite slow - on my machine, it's 5x slower than
modifying an unlabelled metric).

```
use prom::*;
# let is_admin = |_| "";
metric_add!(foobar; user=7, admin=is_admin(7); 2.0);
metric_add!(foobar; user=2, admin=is_admin(2); 12.3);
std::thread::spawn(|| run_http_server(1234));
// $ curl localhost:1234
// foobar{admin="false",user="2"} 12.3
// foobar{admin="true",user="7"} 2
```

The HTTP server is extremely dumb and can only handle one client at a time,
but typically that doesn't matter.  Updating the metrics, on the other hand,
is very fast.  For instance, incrementing an unlabelled metric takes around
30ns on my work machine, around 45ns on my laptop.

When I say that this library is "simple", I'm describing the API, but also
the code.  The whole thing is 100 sloc and doesn't do anything too fancy -
take a look!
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

type Labels = Vec<(&'static str, Box<dyn fmt::Display + Send>)>;

pub mod inner {
    use super::*;

    /// Set the given metric to the specified value.
    #[inline]
    pub fn set(name: &'static str, labels: Labels, x: f64) {
        CHAN.0.send((name, labels, Action::Set(x))).unwrap();
    }

    /// Increment the given metric by the specified amount.
    #[inline]
    pub fn add(name: &'static str, labels: Labels, x: f64) {
        CHAN.0.send((name, labels, Action::Inc(x))).unwrap();
    }
}

/// Set the given metric to the specified value.
#[macro_export]
macro_rules! metric_set {
    ($name:ident; $x:expr) => {
        prom::set(stringify!($name), vec![], $x);
    };
    ($name:ident; $($key:ident = $val:expr),*; $x:expr) => {
        prom::set(stringify!($name), vec![$((stringify!($key), Box::new($val)))*], $x);
    };
}

/// Increment the given metric by the specified amount.
#[macro_export]
macro_rules! metric_add {
    ($name:ident; $x:expr) => {
        prom::add(stringify!($name), vec![], $x);
    };
    ($name:ident; $($key:ident = $val:expr),*; $x:expr) => {
        prom::add(stringify!($name), vec![$((stringify!($key), Box::new($val))),*], $x);
    };
}

/// Operations which regular threads can send to the metrics-serving thread.
type Op = (&'static str, Labels, Action);

enum Action {
    Inc(f64),
    Set(f64),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct LabelsDisplay(BTreeMap<&'static str, String>);
impl LabelsDisplay {
    fn new(labels: Labels) -> LabelsDisplay {
        let labels = labels
            .into_iter()
            .map(|(k, v)| (k, v.to_string()))
            .collect::<BTreeMap<_, _>>();
        LabelsDisplay(labels)
    }
}
impl fmt::Display for LabelsDisplay {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut labels = self.0.iter();
        if let Some(head) = labels.next() {
            f.write_str("{")?;
            f.write_str(head.0)?;
            f.write_str("=")?;
            fmt::Debug::fmt(head.1, f)?;
            for (k, v) in labels {
                f.write_str(",")?;
                f.write_str(k)?;
                f.write_str("=")?;
                fmt::Debug::fmt(v, f)?;
            }
            f.write_str("}")?;
        }
        Ok(())
    }
}

/// Run a metrics server on the given port.  This function doesn't return.
///
/// You can call `inc!()` and `set!()` before starting the server, but you
/// _should_ start it at some point.  If not, the macros will leak memory
/// and get slower over time.
///
/// Only run this function once!  If you _do_ run it twice (with different
/// port numbers), it won't panic or anything, but the metrics served on
/// both ports will be totally messed up.
pub fn run_http_server(port: u16) -> Result<(), std::io::Error> {
    // This thread stores the current value of all the metrics in a map.
    // (We use a BTreeMap so that we can render the metrics in lexicographic
    // order.)  The labels must be sorted.
    let mut metrics = BTreeMap::<(&'static str, LabelsDisplay), f64>::default();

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

    /// How often the metrics-serving thread should wake up to drain the
    /// update channel when there are no new HTTP connections.
    const TIMEOUT: Duration = Duration::from_secs(1);

    // This is the world's simplest HTTP implementation.  It totally ignores
    // the request, and sends a response with no headers or anything.
    let mut events = Events::with_capacity(64);
    let mut buf = [0; 1024];
    loop {
        poll.poll(&mut events, Some(TIMEOUT))?;
        // No point reading `events` - there's only one thing it could be.
        events.clear();
        for (name, labels, action) in CHAN.1.try_iter() {
            let labels = LabelsDisplay::new(labels);
            match action {
                Action::Inc(x) => *metrics.entry((name, labels)).or_insert(0.0) += x,
                Action::Set(x) => *metrics.entry((name, labels)).or_insert(0.0) = x,
            }
        }
        while let Ok((mut conn, _)) = sock.accept_std() {
            // We don't care about the request, but some HTTP clients get
            // upset if you don't at least read it.  Unfortunate.
            let _ = conn.read(&mut buf).unwrap();
            writeln!(conn, "HTTP/1.1 200 OK\r\n").unwrap();
            for ((name, labels), val) in &metrics {
                writeln!(conn, "{}{} {}", name, labels, val).unwrap();
            }
        }
    }
}
