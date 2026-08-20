use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Instant;
use tracing::warn;

#[cfg(feature = "redis")]
use redis;

#[derive(Debug)]
pub enum RateLimiter {
    InMemory(InMemoryRateLimiter),
    Redis(RedisRateLimiter),
}

impl RateLimiter {
    pub fn new(capacity: f64, rate: f64) -> Self {
        Self::InMemory(InMemoryRateLimiter::new(capacity, rate))
    }

    pub fn new_with_optional_redis(redis_url: Option<&str>, capacity: f64, rate: f64) -> Self {
        if let Some(url) = redis_url {
            match RedisRateLimiter::new(url, capacity, rate) {
                Ok(redis_limiter) => return Self::Redis(redis_limiter),
                Err(err) => {
                    warn!(
                        url = %url,
                        error = %err,
                        "Falling back to in-memory rate limiter because Redis is unavailable"
                    );
                }
            }
        }

        Self::InMemory(InMemoryRateLimiter::new(capacity, rate))
    }

    pub async fn acquire(&self, ip: IpAddr) -> bool {
        match self {
            RateLimiter::InMemory(limiter) => limiter.acquire(ip),
            RateLimiter::Redis(limiter) => limiter.acquire(ip).await,
        }
    }
}

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    last_refreshed: Instant,
}

#[derive(Debug)]
pub struct InMemoryRateLimiter {
    buckets: Mutex<HashMap<IpAddr, BucketState>>,
    capacity: f64,
    rate: f64,
}

impl InMemoryRateLimiter {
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

#[cfg(feature = "redis")]
#[derive(Debug)]
pub struct RedisRateLimiter {
    client: redis::Client,
    capacity: f64,
    rate: f64,
}

#[cfg(not(feature = "redis"))]
pub struct RedisRateLimiter;

#[cfg(not(feature = "redis"))]
impl std::fmt::Debug for RedisRateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisRateLimiter").finish()
    }
}

impl RedisRateLimiter {
    #[cfg(feature = "redis")]
    pub fn new(url: &str, capacity: f64, rate: f64) -> Result<Self, redis::RedisError> {
        let client = redis::Client::open(url)?;
        Ok(Self {
            client,
            capacity,
            rate,
        })
    }

    #[cfg(not(feature = "redis"))]
    pub fn new(_url: &str, _capacity: f64, _rate: f64) -> Result<Self, anyhow::Error> {
        Err(anyhow::anyhow!(
            "Redis support is disabled. Enable the `redis` feature."
        ))
    }

    #[cfg(feature = "redis")]
    pub async fn acquire(&self, ip: IpAddr) -> bool {
        if let Ok(mut con) = self.client.get_multiplexed_async_connection().await {
            let script = redis::Script::new(
                r#"
                local key = KEYS[1]
                local capacity = tonumber(ARGV[1])
                local rate = tonumber(ARGV[2])
                local now = tonumber(ARGV[3])
                
                local state = redis.call('HMGET', key, 'tokens', 'last_update')
                local tokens = tonumber(state[1])
                local last_update = tonumber(state[2])
                
                if tokens == nil then
                    tokens = capacity
                    last_update = now
                end
                
                local elapsed = now - last_update
                tokens = tokens + (elapsed * rate)
                if tokens > capacity then
                    tokens = capacity
                end
                
                if tokens < 1 then
                    return 0
                else
                    tokens = tokens - 1
                    redis.call('HMSET', key, 'tokens', tokens, 'last_update', now)
                    redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
                    return 1
                end
            "#,
            );

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs_f64();
            let key = format!("logstream_proxy_rate_limit:{}", ip);
            let result: redis::RedisResult<i32> = script
                .key(key)
                .arg(self.capacity)
                .arg(self.rate)
                .arg(now)
                .invoke_async(&mut con)
                .await;

            return matches!(result, Ok(1));
        }
        // Fallback to allow if redis is down
        true
    }

    #[cfg(not(feature = "redis"))]
    pub async fn acquire(&self, _ip: IpAddr) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn new_rate_limiter_defaults_to_in_memory() {
        let limiter = RateLimiter::new(2.0, 5.0);

        assert!(matches!(limiter, RateLimiter::InMemory(_)));
    }

    #[test]
    fn new_with_optional_redis_without_url_falls_back_to_in_memory() {
        let limiter = RateLimiter::new_with_optional_redis(None, 2.0, 5.0);

        assert!(matches!(limiter, RateLimiter::InMemory(_)));
    }

    #[test]
    fn new_with_invalid_optional_redis_falls_back_to_in_memory() {
        let limiter = RateLimiter::new_with_optional_redis(Some(""), 2.0, 5.0);

        assert!(matches!(limiter, RateLimiter::InMemory(_)));
    }

    #[tokio::test]
    async fn in_memory_limiter_acquire_respects_capacity() {
        let limiter = InMemoryRateLimiter::new(1.0, 1000.0);
        let ip = "127.0.0.1".parse::<IpAddr>().unwrap();

        assert!(limiter.acquire(ip));
        assert!(!limiter.acquire(ip));

        sleep(Duration::from_millis(20));
        assert!(limiter.acquire(ip));
    }

    #[tokio::test]
    async fn acquire_uses_in_memory_implementation_when_no_redis() {
        let limiter = RateLimiter::new_with_optional_redis(None, 1.0, 5.0);
        let ip = "10.0.0.1".parse::<IpAddr>().unwrap();

        assert!(limiter.acquire(ip).await);
        assert!(!limiter.acquire(ip).await);
    }
}
