# Bounded MPMC Queue (Rust)

## Overview

This project implements a **bounded multi-producer multi-consumer (MPMC) queue** in Rust using only the standard library (`std`).

The queue supports:

* Multiple concurrent producers and consumers
* Blocking and non-blocking operations
* Fixed capacity (bounded behavior)
* Correct synchronization under contention

---

## Features

* Thread-safe queue using `Mutex` and `Condvar`
* Blocking APIs:

  * `push` (waits if full)
  * `pop` (waits if empty)
* Non-blocking APIs:

  * `try_push`
  * `try_pop`
* FIFO semantics with respect to insertion order
* Safe under heavy contention

---

## Implementation Details

### Design

The queue is implemented using:

* `Mutex<Inner<T>>` → protects shared state
* `Condvar` → coordinates waiting threads
* `VecDeque<T>` → underlying FIFO buffer

```text
Producers → push → [ Queue ] → pop → Consumers
```

### Key Components

* **Mutex**
  Ensures only one thread modifies the queue at a time.

* **Condition Variables**

  * `not_full`: producers wait when queue is full
  * `not_empty`: consumers wait when queue is empty

* **While loops for waiting**
  Handles spurious wakeups and ensures correctness.

---

## API

```rust
pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self where Self: Sized;

    fn push(&self, item: T);
    fn pop(&self) -> T;

    fn try_push(&self, item: T) -> Result<(), T>;
    fn try_pop(&self) -> Option<T>;
}
```

---
## Tests

The implementation includes:

* Single-thread correctness tests
* Non-blocking API tests (`try_push`, `try_pop`)
* Multi-thread producer/consumer tests
* High-contention tests with multiple threads

Run tests:

```bash
cargo test
```

---

## Benchmark

### Methodology

* Fixed total workload: **1,000,000 items**
* Each item is:

  * pushed once
  * popped once
* Throughput measured as:

```text
ops/sec = (pushes + pops) / elapsed_time
```

* Tested across:

  * Thread counts: 1, 2, 4, 8, 16
  * Capacities: 64, 256, 1024
  * Asymmetric workloads (e.g., 8 producers / 2 consumers)

---

### Results

```text
P:1 C:1 Cap:64 => 1230162.55 ops/sec
P:1 C:1 Cap:256 => 1292975.08 ops/sec
P:1 C:1 Cap:1024 => 1203907.64 ops/sec
P:2 C:2 Cap:64 => 862854.43 ops/sec
P:2 C:2 Cap:256 => 963689.71 ops/sec
P:2 C:2 Cap:1024 => 1123550.96 ops/sec
P:4 C:4 Cap:64 => 723577.07 ops/sec
P:4 C:4 Cap:256 => 856811.16 ops/sec
P:4 C:4 Cap:1024 => 914158.59 ops/sec
P:8 C:8 Cap:64 => 675292.95 ops/sec
P:8 C:8 Cap:256 => 751343.32 ops/sec
P:8 C:8 Cap:1024 => 856549.43 ops/sec
P:16 C:16 Cap:64 => 644202.62 ops/sec
P:16 C:16 Cap:256 => 805406.11 ops/sec
P:16 C:16 Cap:1024 => 824755.73 ops/sec
P:8 C:2 Cap:256 => 457366.86 ops/sec
P:2 C:8 Cap:256 => 384659.41 ops/sec
```

---

## Observations

* Throughput decreases as thread count increases due to **mutex contention**
* Larger capacity improves throughput by reducing blocking
* Asymmetric workloads reveal:

  * Producer-heavy → queue fills quickly → producers block
  * Consumer-heavy → queue drains quickly → consumers block

---

## Limitations

* Single mutex limits scalability under high contention
* Condition variables introduce context-switch overhead
* No fairness guarantees between threads
* Not lock-free

---

## How to Run

### Run tests

```bash
cargo test
```

### Run benchmark

```bash
cargo run --bin benchmark
```
