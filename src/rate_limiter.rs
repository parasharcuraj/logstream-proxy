use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    last_refreshed: Instant,
}

#[derive(Debug)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<IpAddr, BucketState>>,
    capacity: f64,
    rate: f64,
}

impl RateLimiter {
    pub fn new(capacity: f64, rate: f64) -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            capacity,
            rate,
        }
    }

    pub fn acquire(&self, ip: IpAddr) -> bool {
        let mut buckets = self.buckets.lock().unwrap();
        let now = Instant::now();
        let bucket = buckets.entry(ip).or_insert_with(|| BucketState {
            tokens: self.capacity,
            last_refreshed: now,
        });

        let elapsed = now.duration_since(bucket.last_refreshed).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate).min(self.capacity);
        bucket.last_refreshed = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_rate_limiter_basic() {
        let limiter = RateLimiter::new(2.0, 1.0);
        let ip: IpAddr = "127.0.0.1".parse().unwrap();

        // Initial burst: capacity is 2
        assert!(limiter.acquire(ip));
        assert!(limiter.acquire(ip));
        // 3rd attempt fails
        assert!(!limiter.acquire(ip));

        // Sleep to accumulate tokens (accumulate 1 token in 1.1s)
        thread::sleep(Duration::from_millis(1100));
        assert!(limiter.acquire(ip));
        assert!(!limiter.acquire(ip));
    }
}
