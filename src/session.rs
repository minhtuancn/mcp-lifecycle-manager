use crate::lifecycle::Lease;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

pub struct Sessions {
    entries: HashMap<String, (Instant, Lease)>,
    limit: usize,
    ttl: Duration,
}
impl Sessions {
    pub fn new(limit: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            limit,
            ttl,
        }
    }
    pub fn retain_generation(&mut self, generation: u64) {
        self.entries
            .retain(|_, (_, lease)| lease.generation >= generation);
    }
    pub fn expire(&mut self) {
        self.entries
            .retain(|_, (last, _)| last.elapsed() < self.ttl);
    }
    pub fn has_capacity(&mut self) -> bool {
        self.expire();
        self.entries.len() < self.limit
    }
    pub fn insert(&mut self, id: String, lease: Lease) -> Result<(), Lease> {
        self.expire();
        if self.entries.contains_key(&id) || self.entries.len() >= self.limit {
            return Err(lease);
        }
        self.entries.insert(id, (Instant::now(), lease));
        Ok(())
    }
    pub fn touch(&mut self, id: &str) -> bool {
        self.expire();
        if let Some((last, _)) = self.entries.get_mut(id) {
            *last = Instant::now();
            true
        } else {
            false
        }
    }
    pub fn remove(&mut self, id: &str) {
        self.entries.remove(id);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::Engine;
    #[tokio::test]
    async fn capacity_and_removal() {
        let e = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let mut s = Sessions::new(1, Duration::from_secs(300));
        assert!(s.insert("a".into(), e.acquire().await.unwrap()).is_ok());
        assert!(s.insert("b".into(), e.acquire().await.unwrap()).is_err());
        assert!(!s.has_capacity());
        assert!(s.touch("a"));
        assert!(!s.touch("b"));
        s.remove("a");
        assert!(s.has_capacity());
        assert!(s.insert("b".into(), e.acquire().await.unwrap()).is_ok());
    }
    #[tokio::test]
    async fn expires() {
        let e = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let mut s = Sessions::new(3, Duration::ZERO);
        assert!(s.insert("a".into(), e.acquire().await.unwrap()).is_ok());
        assert!(!s.touch("a"));
    }
}
