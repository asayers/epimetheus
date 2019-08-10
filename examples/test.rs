use prom::*;
use std::thread;
use std::time::*;

fn main() {
    thread::spawn(move || run_http_server(4321));
    thread::spawn(move || send_metrics_test());
    thread::spawn(move || send_metrics_test());
    thread::spawn(move || send_metrics_test());
    thread::spawn(move || bench_metrics());
    thread::spawn(move || bench_metrics_labeled());
    thread::sleep(Duration::from_secs(99999));
}

fn send_metrics_test() {
    loop {
        metric_add!(foobar; 2.5);
        thread::sleep(Duration::from_secs(1));
    }
}

fn bench_metrics_labeled() {
    loop {
        let t1 = Instant::now();
        for _ in 0..1000 {
            let result = "failed";
            metric_add!(barqux; user=1, result=result; 2.5);
        }
        let d = t1.elapsed();
        metric_add!(bench_seconds_sum; labeled=true; d.as_nanos() as f64 / 1_000_000_000.0);
        metric_add!(bench_seconds_count; labeled=true; 1000.0);
        println!("{:?}", d);
        thread::sleep(Duration::from_secs(1));
    }
}
fn bench_metrics() {
    loop {
        let t1 = Instant::now();
        for _ in 0..1000 {
            metric_add!(barqux; 2.5);
        }
        let d = t1.elapsed();
        metric_add!(bench_seconds_sum; labeled=false; d.as_nanos() as f64 / 1_000_000_000.0);
        metric_add!(bench_seconds_count; labeled=false; 1000.0);
        println!("{:?}", d);
        thread::sleep(Duration::from_secs(1));
    }
}
