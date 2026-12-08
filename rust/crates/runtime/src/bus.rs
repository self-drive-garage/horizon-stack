use serde::{Deserialize, Serialize};
use std::any::{Any, TypeId};
use std::collections::{BTreeMap, VecDeque};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, Weak};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OverflowPolicy {
    DropNewest,
    Reject,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeliveryPolicy {
    Latest,
    Bounded {
        capacity: usize,
        overflow: OverflowPolicy,
    },
    /// Ordered events: overflow rejects the publication and latches a fault
    /// observable by each subscriber. It never silently evicts an event.
    Critical {
        capacity: usize,
    },
}
impl DeliveryPolicy {
    pub fn capacity(&self) -> usize {
        match self {
            Self::Latest => 1,
            Self::Bounded { capacity, .. } | Self::Critical { capacity } => *capacity,
        }
    }
    fn rejects(&self) -> bool {
        matches!(
            self,
            Self::Critical { .. }
                | Self::Bounded {
                    overflow: OverflowPolicy::Reject,
                    ..
                }
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InputSelection {
    Latest,
    SameObservation,
    Ordered,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageId {
    pub topic: String,
    pub source: String,
    pub sequence: u64,
}

/// Freshness times use the runtime's monotonic clock domain. Original sensor
/// clocks and mapping uncertainty must additionally be retained in the payload.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Stamp {
    pub observation_id: u64,
    pub source_time_ns: u64,
    pub published_time_ns: u64,
    pub expires_at_ns: u64,
    pub authority_generation: u64,
}
impl Stamp {
    pub fn new(source_time_ns: u64, observation_id: u64) -> Self {
        Self {
            observation_id,
            source_time_ns,
            published_time_ns: source_time_ns,
            expires_at_ns: u64::MAX,
            authority_generation: 0,
        }
    }
    pub fn valid_at(&self, now_ns: u64, max_age_ns: u64) -> bool {
        now_ns >= self.source_time_ns
            && now_ns >= self.published_time_ns
            && self.published_time_ns >= self.source_time_ns
            && now_ns < self.expires_at_ns
            && now_ns - self.source_time_ns <= max_age_ns
    }
}

#[derive(Debug)]
pub struct Envelope<T> {
    pub id: MessageId,
    pub stamp: Stamp,
    pub value: Arc<T>,
}
impl<T> Clone for Envelope<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            stamp: self.stamp,
            value: self.value.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ErasedEnvelope {
    pub id: MessageId,
    pub stamp: Stamp,
    pub value: Arc<dyn Any + Send + Sync>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BusError {
    InvalidTopic(String),
    InvalidSource,
    TypeMismatch(String),
    PolicyMismatch(String),
    UnknownTopic(String),
    Overflow(String),
    Poisoned,
    SequenceExhausted,
}
impl std::fmt::Display for BusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for BusError {}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueueStats {
    pub received: u64,
    pub dropped: u64,
    pub superseded: u64,
    pub overflow_latched: bool,
}
struct Inbox {
    queue: VecDeque<ErasedEnvelope>,
    stats: QueueStats,
    policy: DeliveryPolicy,
}
struct TopicState {
    history: VecDeque<ErasedEnvelope>,
    subscribers: Vec<Weak<Mutex<Inbox>>>,
    sequence: u64,
    rejected: u64,
}
struct TopicInner {
    name: String,
    type_id: TypeId,
    type_name: String,
    policy: DeliveryPolicy,
    state: Mutex<TopicState>,
}

#[derive(Clone, Default)]
pub struct Bus {
    topics: Arc<Mutex<BTreeMap<String, Arc<TopicInner>>>>,
}
impl Bus {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn topic<T: Send + Sync + 'static>(
        &self,
        name: &str,
        policy: DeliveryPolicy,
    ) -> Result<Topic<T>, BusError> {
        if name.is_empty() || policy.capacity() == 0 {
            return Err(BusError::InvalidTopic(name.into()));
        }
        let mut topics = self.topics.lock().map_err(|_| BusError::Poisoned)?;
        if let Some(inner) = topics.get(name) {
            if inner.type_id != TypeId::of::<T>() {
                return Err(BusError::TypeMismatch(name.into()));
            }
            if inner.policy != policy {
                return Err(BusError::PolicyMismatch(name.into()));
            }
            return Ok(Topic {
                inner: inner.clone(),
                marker: PhantomData,
            });
        }
        let inner = Arc::new(TopicInner {
            name: name.into(),
            type_id: TypeId::of::<T>(),
            type_name: std::any::type_name::<T>().into(),
            policy,
            state: Mutex::new(TopicState {
                history: VecDeque::new(),
                subscribers: Vec::new(),
                sequence: 0,
                rejected: 0,
            }),
        });
        topics.insert(name.into(), inner.clone());
        Ok(Topic {
            inner,
            marker: PhantomData,
        })
    }
    pub fn topic_type(&self, name: &str) -> Option<String> {
        self.topics
            .lock()
            .ok()?
            .get(name)
            .map(|t| t.type_name.clone())
    }
    pub fn topic_names(&self) -> Vec<String> {
        self.topics
            .lock()
            .map(|t| t.keys().cloned().collect())
            .unwrap_or_default()
    }
    pub(crate) fn subscribe_erased(&self, name: &str) -> Result<InputQueue, BusError> {
        let topic = self
            .topics
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .get(name)
            .cloned()
            .ok_or_else(|| BusError::UnknownTopic(name.into()))?;
        let mut state = topic.state.lock().map_err(|_| BusError::Poisoned)?;
        let mut queue = VecDeque::new();
        if matches!(topic.policy, DeliveryPolicy::Latest)
            && let Some(value) = state.history.back()
        {
            queue.push_back(value.clone());
        }
        let inbox = Arc::new(Mutex::new(Inbox {
            queue,
            stats: QueueStats::default(),
            policy: topic.policy.clone(),
        }));
        state.subscribers.push(Arc::downgrade(&inbox));
        Ok(InputQueue {
            inbox,
            critical: matches!(topic.policy, DeliveryPolicy::Critical { .. }),
        })
    }
    pub(crate) fn publish_erased(
        &self,
        publication: Publication,
        source: &str,
        now: u64,
    ) -> Result<MessageId, BusError> {
        let topic = self
            .topics
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .get(&publication.topic)
            .cloned()
            .ok_or_else(|| BusError::UnknownTopic(publication.topic.clone()))?;
        if topic.type_id != publication.type_id {
            return Err(BusError::TypeMismatch(publication.topic));
        }
        let mut stamp = publication.stamp;
        stamp.published_time_ns = now;
        publish_inner(&topic, source, stamp, publication.value)
    }
}

pub struct Topic<T> {
    inner: Arc<TopicInner>,
    marker: PhantomData<T>,
}
impl<T> Clone for Topic<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            marker: PhantomData,
        }
    }
}
impl<T: Send + Sync + 'static> Topic<T> {
    pub fn name(&self) -> &str {
        &self.inner.name
    }
    pub fn publisher(&self, source: &str) -> Publisher<T> {
        Publisher {
            topic: self.clone(),
            source: source.into(),
        }
    }
    pub fn publish(&self, source: &str, stamp: Stamp, value: T) -> Result<MessageId, BusError> {
        publish_inner(&self.inner, source, stamp, Arc::new(value))
    }
    pub fn subscribe(&self) -> Result<Subscriber<T>, BusError> {
        let mut state = self.inner.state.lock().map_err(|_| BusError::Poisoned)?;
        let mut queue = VecDeque::new();
        // State topics retain one value; event topics never replay old commands
        // into a newly started subscriber/session.
        if matches!(self.inner.policy, DeliveryPolicy::Latest)
            && let Some(value) = state.history.back()
        {
            queue.push_back(value.clone());
        }
        let inbox = Arc::new(Mutex::new(Inbox {
            queue,
            stats: QueueStats::default(),
            policy: self.inner.policy.clone(),
        }));
        state.subscribers.push(Arc::downgrade(&inbox));
        Ok(Subscriber {
            inbox,
            marker: PhantomData,
        })
    }
    /// A recorder/observer gets an independently bounded, drop-newest queue.
    /// Its backpressure never rejects control publications, even on a Critical
    /// topic. The observer must record QueueStats::dropped as collection gaps.
    pub fn subscribe_observer(&self, capacity: usize) -> Result<Subscriber<T>, BusError> {
        if capacity == 0 {
            return Err(BusError::InvalidTopic(self.name().into()));
        }
        let mut state = self.inner.state.lock().map_err(|_| BusError::Poisoned)?;
        let mut queue = VecDeque::new();
        if matches!(self.inner.policy, DeliveryPolicy::Latest)
            && let Some(value) = state.history.back()
        {
            queue.push_back(value.clone());
        }
        let inbox = Arc::new(Mutex::new(Inbox {
            queue,
            stats: QueueStats::default(),
            policy: DeliveryPolicy::Bounded {
                capacity,
                overflow: OverflowPolicy::DropNewest,
            },
        }));
        state.subscribers.push(Arc::downgrade(&inbox));
        Ok(Subscriber {
            inbox,
            marker: PhantomData,
        })
    }
    pub fn latest(&self) -> Result<Option<Envelope<T>>, BusError> {
        let state = self.inner.state.lock().map_err(|_| BusError::Poisoned)?;
        state.history.back().cloned().map(typed).transpose()
    }
    pub fn rejected_publications(&self) -> Result<u64, BusError> {
        Ok(self
            .inner
            .state
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .rejected)
    }
}

pub struct Publisher<T> {
    topic: Topic<T>,
    source: String,
}
impl<T> Clone for Publisher<T> {
    fn clone(&self) -> Self {
        Self {
            topic: self.topic.clone(),
            source: self.source.clone(),
        }
    }
}
impl<T: Send + Sync + 'static> Publisher<T> {
    pub fn publish(&self, stamp: Stamp, value: T) -> Result<MessageId, BusError> {
        self.topic.publish(&self.source, stamp, value)
    }
}

pub struct Subscriber<T> {
    inbox: Arc<Mutex<Inbox>>,
    marker: PhantomData<T>,
}
impl<T: Send + Sync + 'static> Subscriber<T> {
    pub fn try_recv(&mut self) -> Result<Option<Envelope<T>>, BusError> {
        self.inbox
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .queue
            .pop_front()
            .map(typed)
            .transpose()
    }
    pub fn stats(&self) -> Result<QueueStats, BusError> {
        Ok(self.inbox.lock().map_err(|_| BusError::Poisoned)?.stats)
    }
    pub fn clear_overflow(&mut self) -> Result<(), BusError> {
        self.inbox
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .stats
            .overflow_latched = false;
        Ok(())
    }
}
fn typed<T: Send + Sync + 'static>(e: ErasedEnvelope) -> Result<Envelope<T>, BusError> {
    let value = e
        .value
        .downcast::<T>()
        .map_err(|_| BusError::TypeMismatch(e.id.topic.clone()))?;
    Ok(Envelope {
        id: e.id,
        stamp: e.stamp,
        value,
    })
}

fn publish_inner(
    topic: &TopicInner,
    source: &str,
    stamp: Stamp,
    value: Arc<dyn Any + Send + Sync>,
) -> Result<MessageId, BusError> {
    if source.is_empty() {
        return Err(BusError::InvalidSource);
    }
    let mut state = topic.state.lock().map_err(|_| BusError::Poisoned)?;
    state.subscribers.retain(|s| s.strong_count() > 0);
    let inboxes: Vec<_> = state.subscribers.iter().filter_map(Weak::upgrade).collect();
    // The topic lock serializes publishers, so checking all queues before
    // enqueue prevents partial fanout on a critical-event overflow.
    if topic.policy.rejects() {
        let mut full = false;
        for inbox in &inboxes {
            let mut inbox = inbox.lock().map_err(|_| BusError::Poisoned)?;
            if inbox.policy.rejects() && inbox.queue.len() >= inbox.policy.capacity() {
                inbox.stats.dropped += 1;
                inbox.stats.overflow_latched = true;
                full = true;
            }
        }
        if full {
            state.rejected += 1;
            return Err(BusError::Overflow(topic.name.clone()));
        }
    }
    state.sequence = state
        .sequence
        .checked_add(1)
        .ok_or(BusError::SequenceExhausted)?;
    let id = MessageId {
        topic: topic.name.clone(),
        source: source.into(),
        sequence: state.sequence,
    };
    let envelope = ErasedEnvelope {
        id: id.clone(),
        stamp,
        value,
    };
    for inbox in inboxes {
        let mut inbox = inbox.lock().map_err(|_| BusError::Poisoned)?;
        if matches!(inbox.policy, DeliveryPolicy::Latest) {
            if !inbox.queue.is_empty() {
                inbox.stats.superseded += inbox.queue.len() as u64;
                inbox.queue.clear();
            }
        } else if inbox.queue.len() >= inbox.policy.capacity() {
            inbox.stats.dropped += 1;
            continue;
        }
        inbox.queue.push_back(envelope.clone());
        inbox.stats.received += 1;
    }
    if state.history.len() >= topic.policy.capacity() {
        state.history.pop_front();
    }
    state.history.push_back(envelope);
    Ok(id)
}

/// Type-erased internally, but constructed only from a typed Topic handle.
/// Returning these from a component permits the scheduler to reject late output
/// before it reaches subscribers.
pub struct Publication {
    pub(crate) topic: String,
    pub(crate) type_id: TypeId,
    pub(crate) value: Arc<dyn Any + Send + Sync>,
    pub(crate) stamp: Stamp,
}
impl Publication {
    pub fn new<T: Send + Sync + 'static>(topic: &Topic<T>, value: T, stamp: Stamp) -> Self {
        Self {
            topic: topic.name().into(),
            type_id: TypeId::of::<T>(),
            value: Arc::new(value),
            stamp,
        }
    }
    pub fn topic(&self) -> &str {
        &self.topic
    }
    pub fn stamp(&self) -> Stamp {
        self.stamp
    }
}

pub(crate) struct InputQueue {
    inbox: Arc<Mutex<Inbox>>,
    pub critical: bool,
}
impl InputQueue {
    pub fn pending(&self) -> Result<Vec<ErasedEnvelope>, BusError> {
        Ok(self
            .inbox
            .lock()
            .map_err(|_| BusError::Poisoned)?
            .queue
            .iter()
            .cloned()
            .collect())
    }
    pub fn overflowed(&self) -> bool {
        self.inbox
            .lock()
            .map(|q| q.stats.overflow_latched)
            .unwrap_or(true)
    }
    pub fn consume_through(&self, sequence: u64) -> Result<(), BusError> {
        let mut inbox = self.inbox.lock().map_err(|_| BusError::Poisoned)?;
        while inbox
            .queue
            .front()
            .is_some_and(|e| e.id.sequence <= sequence)
        {
            inbox.queue.pop_front();
        }
        Ok(())
    }
    pub fn reset(&self) -> Result<(), BusError> {
        let mut inbox = self.inbox.lock().map_err(|_| BusError::Poisoned)?;
        inbox.queue.clear();
        inbox.stats.overflow_latched = false;
        Ok(())
    }
}
