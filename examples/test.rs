use prom_simple::*;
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
        inc!("foobar"; 2.5);
        thread::sleep(Duration::from_secs(1));
    }
}

fn bench_metrics_labeled() {
    loop {
        let t1 = Instant::now();
        for _ in 0..1000 {
            // inc("barqux", Labels(vec![("user", 1.to_string())]), 2.5);
            inc!("barqux"; "user", 1,; 2.5);
        }
        let d = t1.elapsed();
        inc!("bench_seconds_sum"; d.as_nanos() as f64 / 1_000_000_000.0);
        inc!("bench_seconds_count"; 1000.0);
        println!("{:?}", d);
        thread::sleep(Duration::from_secs(1));
    }
}
fn bench_metrics() {
    loop {
        let t1 = Instant::now();
        for _ in 0..1000 {
            inc!("barqux"; 2.5);
        }
        let d = t1.elapsed();
        inc!("bench_seconds_sum"; d.as_nanos() as f64 / 1_000_000_000.0);
        inc!("bench_seconds_count"; 1000.0);
        println!("{:?}", d);
        thread::sleep(Duration::from_secs(1));
    }
}
