use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    fn push(&self, item: T);
    fn pop(&self) -> T;

    fn try_push(&self, item: T) -> Result<(), T>;
    fn try_pop(&self) -> Option<T>;
}

pub struct MpmcQueue<T> {
    inner: Mutex<Inner<T>>,
    not_empty: Condvar,
    not_full: Condvar,
}

struct Inner<T> {
    queue: VecDeque<T>,
    capacity: usize,
}

impl<T: Send> BoundedQueue<T> for MpmcQueue<T> {
    fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                queue: VecDeque::with_capacity(capacity),
                capacity,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    fn push(&self, item: T) {
        let mut guard = self.inner.lock().unwrap();

        while guard.queue.len() == guard.capacity {
            guard = self.not_full.wait(guard).unwrap();
        }

        guard.queue.push_back(item);
        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut guard = self.inner.lock().unwrap();

        while guard.queue.is_empty() {
            guard = self.not_empty.wait(guard).unwrap();
        }

        let item = guard.queue.pop_front().unwrap();
        self.not_full.notify_one();

        item
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();

        if guard.queue.len() == guard.capacity {
            return Err(item);
        }

        guard.queue.push_back(item);
        self.not_empty.notify_one();

        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();

        let item = guard.queue.pop_front();

        if item.is_some() {
            self.not_full.notify_one();
        }

        item
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::thread;

    #[test]
    fn single_thread() {
        let q = MpmcQueue::new(2);

        q.push(1);
        q.push(2);

        assert_eq!(q.pop(), 1);
        assert_eq!(q.pop(), 2);
    }

    #[test]
    fn try_methods() {
        let q = MpmcQueue::new(1);

        assert!(q.try_pop().is_none());

        assert!(q.try_push(10).is_ok());
        assert!(q.try_push(20).is_err());

        assert_eq!(q.try_pop(), Some(10));
    }

    #[test]
    fn multi_thread_correctness() {
        let q = Arc::new(MpmcQueue::new(100));
        let total_items = 10_000;

        let results = Arc::new(Mutex::new(Vec::new()));
        let mut handles = vec![];

        // Producer
        {
            let q = q.clone();
            handles.push(thread::spawn(move || {
                for i in 0..total_items {
                    q.push(i);
                }
            }));
        }

        // Consumer
        {
            let q = q.clone();
            let results = results.clone();

            handles.push(thread::spawn(move || {
                for _ in 0..total_items {
                    let v = q.pop();
                    results.lock().unwrap().push(v);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let res = results.lock().unwrap();
        assert_eq!(res.len(), total_items);
    }

    #[test]
    fn multi_producer_consumer() {
        let q = Arc::new(MpmcQueue::new(100));
        let producers = 4;
        let consumers = 4;
        let total_items = 20_000;

        let results = Arc::new(Mutex::new(Vec::new()));
        let mut handles = vec![];

        // distribute correctly
        let base_push = total_items / producers;
        let extra_push = total_items % producers;

        let base_pop = total_items / consumers;
        let extra_pop = total_items % consumers;

        for i in 0..producers {
            let q = q.clone();
            let count = base_push + if i < extra_push { 1 } else { 0 };

            handles.push(thread::spawn(move || {
                for j in 0..count {
                    q.push((i, j));
                }
            }));
        }

        for i in 0..consumers {
            let q = q.clone();
            let results = results.clone();
            let count = base_pop + if i < extra_pop { 1 } else { 0 };

            handles.push(thread::spawn(move || {
                for _ in 0..count {
                    let v = q.pop();
                    results.lock().unwrap().push(v);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let res = results.lock().unwrap();
        assert_eq!(res.len(), total_items);
    }
}