/*! An easy-to-use prometheus-compatible metrics library

A metric has a name and a value of type `f64`.  There is a single global
set of metrics which can be set or incremented from any thread.

```
use epimetheus::metric;

metric!(foobar).set(12.3);
metric!(foobar).add(0.7);
```

If you increment a metric which has never been set, it is
considered to start from zero.

```
# use epimetheus::metric;
metric!(barqux).add(6.5);
```

You can include labels.  A metric's name must be known at compile-time,
but the label values can be any runtime value which implements `Display`.
This can be useful, but comes at a performance cost (see notes below).

```
# use epimetheus::metric;
# struct User { id: usize, admin: bool }
let my_user = User { id: 7, admin: true };
metric!(whizzbang{user=my_user.id, admin=my_user.admin}).add(2.0);
```

Any rust expression is allowed:

```
# use epimetheus::metric;
metric!(whizzbang{user=1+1, admin=true && false}).add(12.3);
```

The first time you update a metric, a thread is spawned which acts as a very
basic HTTP server.  Connect to the server to see the current values of all
metrics.  Metrics appear in the output after being updated for the first time.

```text
$ curl localhost:9898
barqux 6.5
foobar 20
whizzbang{admin="false",user="2"} 12.3
whizzbang{admin="true",user="7"} 2
```

By default the HTTP server runs on port 9898, but you can change this by
setting the `RUST_METRICS_PORT` environment variable.  Tip: If you want to
specify the metrics port in your application iteself, do this at the start
of your `main()` function like so:

```
std::env::set_var("RUST_METRICS_PORT", "1234");
```

Make sure you do this _before_ updating any metrics.

*/

use crossbeam_channel::Sender;
use log::*;
use mio::*;
use once_cell::sync::OnceCell;
use std::collections::BTreeMap;
use std::fmt;
use std::io::prelude::*;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

/// The global update channel.
static CHAN: OnceCell<Sender<(Metric, Action)>> = OnceCell::new();

/// A named metric;  it has a associated global mutable `f64` value.
///
/// You can create these by hand, but you might find it more convenient to
/// use the `metric!()` macro.
pub struct Metric {
    pub name: &'static str,
    pub labels: Labels,
}
type Labels = Vec<(&'static str, Box<dyn fmt::Display + Send>)>;
enum Action {
    Inc(f64),
    Set(f64),
}

impl Metric {
    /// Set the metric to the specified value.
    #[inline]
    pub fn set(self, x: f64) {
        send_chan((self, Action::Set(x)));
    }

    /// Increment the metric by the specified amount.
    #[inline]
    pub fn add(self, x: f64) {
        send_chan((self, Action::Inc(x)));
    }
}

#[inline]
fn send_chan(x: (Metric, Action)) {
    // If there's no HTTP thread, drop the update
    if let Some(chan) = CHAN.get() {
        // If the HTTP thread dies then the Receiver will be dropped and
        // send() will return an error.  This is fine, so we ignore it.
        let _ = chan.send(x);
    }
}

/// Refer to a metric.
#[macro_export]
macro_rules! metric {
    ($name:ident) => {
        epimetheus::Metric {
            name: stringify!($name),
            labels: Vec::new(),
        }
    };
    ($name:ident{$($key:ident = $val:expr),*}) => {
        epimetheus::Metric {
            name: stringify!($name),
            labels: vec![$((stringify!($key), Box::new($val))),*],
        }
    };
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

pub fn spawn_http_server() {
    if let Err(e) = try_spawn_http_server() {
        warn!("HTTP thread failed to start: {}", e);
    }
}

fn try_spawn_http_server() -> Result<(), impl std::error::Error> {
    let (tx, rx) = crossbeam_channel::unbounded();
    CHAN.set(tx)
        .map_err(|_| ())
        .expect("run_http_server() was called twice!");

    // This thread stores the current value of all the metrics in a map.
    // (We use a BTreeMap so the metrics are nicely sorted when we print them.)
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
    // a memory leak and - worse - the metric update latency would suffer.)
    // Therefore we set a timeout while we wait, and drain the channel when
    // someone connects or a timeout occurs.
    let port = std::env::var("RUST_METRICS_PORT")
        .ok()
        .and_then(|x| x.parse::<u16>().ok())
        .unwrap_or(9898);
    let sock = net::TcpListener::bind(&SocketAddr::from((Ipv4Addr::LOCALHOST, port)))?;
    let poll = Poll::new()?;
    poll.register(&sock, Token(0), Ready::readable(), PollOpt::edge())?;
    info!("Listening on port {}", port);

    let mut events = Events::with_capacity(64);
    let mut buf = [0; 1024];
    std::thread::spawn(move || loop {
        poll.poll(&mut events, Some(Duration::from_secs(20)))
            .unwrap();
        // No point reading `events` - there's only one thing it could be.
        events.clear();
        for (metric, action) in rx.try_iter() {
            let labels = LabelsDisplay::new(metric.labels);
            match action {
                Action::Inc(x) => *metrics.entry((metric.name, labels)).or_insert(0.0) += x,
                Action::Set(x) => *metrics.entry((metric.name, labels)).or_insert(0.0) = x,
            }
        }
        // This is the world's simplest HTTP implementation.  It completely
        // ignores the request, unconditionally sending the same response.
        // This response comes with no headers or anything - just a body.
        while let Ok((mut conn, _)) = sock.accept_std() {
            // We don't care about the request, but some HTTP clients get
            // upset if you don't at least read it.  Unfortunate.
            let _ = conn.read(&mut buf).unwrap();
            writeln!(conn, "HTTP/1.1 200 OK\r\n").unwrap();
            for ((name, labels), val) in &metrics {
                writeln!(conn, "{}{} {}", name, labels, val).unwrap();
            }
        }
    });
    Ok::<(), std::io::Error>(())
}
