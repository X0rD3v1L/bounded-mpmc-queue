use std::sync::Arc;
use std::thread;
use std::time::Instant;

use bounded_mpmc_queue::{BoundedQueue, MpmcQueue};

fn run(producers: usize, consumers: usize, capacity: usize) {
    let q = Arc::new(MpmcQueue::new(capacity));
    let total_items = 1_000_000;

    let base_push = total_items / producers;
    let extra_push = total_items % producers;

    let base_pop = total_items / consumers;
    let extra_pop = total_items % consumers;

    let start = Instant::now();
    let mut handles = vec![];

    // Producers
    for i in 0..producers {
        let q = q.clone();
        let count = base_push + if i < extra_push { 1 } else { 0 };

        handles.push(thread::spawn(move || {
            for j in 0..count {
                q.push((i, j));
            }
        }));
    }

    // Consumers
    for i in 0..consumers {
        let q = q.clone();
        let count = base_pop + if i < extra_pop { 1 } else { 0 };

        handles.push(thread::spawn(move || {
            for _ in 0..count {
                q.pop();
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let elapsed = start.elapsed();
    let total_ops = total_items * 2;

    println!(
        "P:{} C:{} Cap:{} => {:.2} ops/sec",
        producers,
        consumers,
        capacity,
        total_ops as f64 / elapsed.as_secs_f64()
    );
}

fn main() {
    let thread_counts = [1, 2, 4, 8, 16];
    let capacities = [64, 256, 1024];

    for &t in &thread_counts {
        for &cap in &capacities {
            run(t, t, cap);
        }
    }

    // Asymmetric (now safe)
    run(8, 2, 256);
    run(2, 8, 256);
}