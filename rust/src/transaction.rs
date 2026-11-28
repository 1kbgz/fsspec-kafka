//! Explicit Kafka transactions. Delivery offsets do not imply transaction commit.
use std::{collections::HashMap, time::Duration};

use fsspec_rs::{ErrorKind, OperationError};
use rdkafka::{
    client::DefaultClientContext,
    config::ClientConfig,
    error::KafkaError,
    producer::{FutureProducer, Producer},
    types::RDKafkaErrorCode,
    util::NaiveRuntime,
};

use crate::{backend::message_record, MessageOffset, NewMessage};

type Result<T> = std::result::Result<T, OperationError>;

#[derive(Clone, Debug)]
pub struct TransactionOptions {
    pub timeout: Duration,
    pub max_batch_bytes: usize,
    pub max_batch_messages: usize,
}
impl Default for TransactionOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            max_batch_bytes: 8 * 1024 * 1024,
            max_batch_messages: 10_000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionState {
    Ready,
    Active,
    CommitPending,
    AbortRequired,
    AbortPending,
    Failed,
    Closed,
}
impl TransactionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Active => "active",
            Self::CommitPending => "commit_pending",
            Self::AbortRequired => "abort_required",
            Self::AbortPending => "abort_pending",
            Self::Failed => "failed",
            Self::Closed => "closed",
        }
    }
}

/// One producer epoch for a caller-chosen transactional ID. Initialization fences older
/// producers using that ID. Only one transaction may be active at a time.
pub struct TransactionalProducer {
    driver: Option<Box<dyn Driver>>,
    state: TransactionState,
    options: TransactionOptions,
}
impl TransactionalProducer {
    pub fn new(
        config: &HashMap<String, String>,
        transactional_id: &str,
        options: TransactionOptions,
    ) -> Result<Self> {
        let config = producer_config(config, transactional_id, &options)?;
        let producer: FutureProducer<DefaultClientContext, NaiveRuntime> =
            config.create().map_err(|e| failure(e).operation(false))?;
        producer
            .init_transactions(options.timeout)
            .map_err(|e| failure(e).operation(false))?;
        Ok(Self {
            driver: Some(Box::new(NativeDriver {
                producer,
                timeout: options.timeout,
            })),
            state: TransactionState::Ready,
            options,
        })
    }
    pub fn state(&self) -> TransactionState {
        self.state
    }
    pub fn begin(&mut self) -> Result<()> {
        self.require(&[TransactionState::Ready])?;
        match self.driver.as_mut().unwrap().begin() {
            Ok(()) => {
                self.state = TransactionState::Active;
                Ok(())
            }
            Err(e) => {
                self.state = TransactionState::Failed;
                Err(e.operation(false))
            }
        }
    }
    /// Wait for delivery of a bounded batch within the current transaction.
    /// Offsets become visible to committed readers only after commit succeeds.
    pub fn produce(
        &mut self,
        topic: &str,
        messages: Vec<NewMessage>,
    ) -> Result<Vec<MessageOffset>> {
        self.require(&[TransactionState::Active])?;
        validate_batch(topic, &messages, &self.options)?;
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        match self.driver.as_mut().unwrap().produce(topic, &messages) {
            Ok(offsets) => Ok(offsets),
            Err(e) => {
                self.state = if e.fatal {
                    TransactionState::Failed
                } else {
                    TransactionState::AbortRequired
                };
                Err(e.operation(false))
            }
        }
    }
    /// Retrying a pending commit repeats the same transaction, never the messages.
    pub fn commit(&mut self) -> Result<()> {
        self.require(&[TransactionState::Active, TransactionState::CommitPending])?;
        match self.driver.as_mut().unwrap().commit() {
            Ok(()) => {
                self.state = TransactionState::Ready;
                Ok(())
            }
            Err(e) => {
                self.state = if e.fatal {
                    TransactionState::Failed
                } else if e.abort_required {
                    TransactionState::AbortRequired
                } else if e.retriable {
                    TransactionState::CommitPending
                } else {
                    TransactionState::Failed
                };
                let unknown = !e.abort_required;
                Err(e.operation(unknown))
            }
        }
    }
    pub fn abort(&mut self) -> Result<()> {
        self.require(&[
            TransactionState::Active,
            TransactionState::AbortRequired,
            TransactionState::AbortPending,
        ])?;
        match self.driver.as_mut().unwrap().abort() {
            Ok(()) => {
                self.state = TransactionState::Ready;
                Ok(())
            }
            Err(e) => {
                self.state = if e.fatal || !e.retriable {
                    TransactionState::Failed
                } else {
                    TransactionState::AbortPending
                };
                Err(e.operation(false))
            }
        }
    }
    /// Abort unfinished work. An unresolved commit must be retried or reconciled by
    /// the caller; close never claims that an uncertain publication was discarded.
    pub fn close(&mut self) -> Result<()> {
        if self.state == TransactionState::Closed {
            return Ok(());
        }
        if self.state == TransactionState::CommitPending {
            return Err(error(ErrorKind::UnknownOutcome, "commit outcome is unresolved; retry commit or reconcile before replacing this producer"));
        }
        let result = if matches!(
            self.state,
            TransactionState::Active
                | TransactionState::AbortRequired
                | TransactionState::AbortPending
        ) {
            self.abort()
        } else {
            Ok(())
        };
        if result.is_ok() {
            self.driver.take();
            self.state = TransactionState::Closed;
        }
        result
    }
    fn require(&self, states: &[TransactionState]) -> Result<()> {
        if states.contains(&self.state) {
            Ok(())
        } else {
            Err(error(
                if self.state == TransactionState::CommitPending {
                    ErrorKind::UnknownOutcome
                } else {
                    ErrorKind::Invalid
                },
                format!(
                    "operation is invalid while transaction is {}",
                    self.state.as_str()
                ),
            ))
        }
    }
}
impl Drop for TransactionalProducer {
    fn drop(&mut self) {
        if matches!(
            self.state,
            TransactionState::Active
                | TransactionState::AbortRequired
                | TransactionState::AbortPending
        ) {
            if let Some(driver) = &mut self.driver {
                let _ = driver.abort();
            }
        }
    }
}

fn producer_config(
    config: &HashMap<String, String>,
    id: &str,
    options: &TransactionOptions,
) -> Result<ClientConfig> {
    if id.is_empty()
        || id.contains('\0')
        || options.timeout.as_millis() == 0
        || options.timeout.as_millis() > i32::MAX as u128
        || options.max_batch_bytes == 0
        || options.max_batch_messages == 0
        || options.max_batch_messages > i32::MAX as usize
        || options.max_batch_bytes.div_ceil(1024) > i32::MAX as usize
    {
        return Err(error(
            ErrorKind::Invalid,
            "transaction ID, timeout, and batch limits must be valid and nonzero",
        ));
    }
    if config
        .get("transactional.id")
        .is_some_and(|value| value != id)
    {
        return Err(error(
            ErrorKind::Invalid,
            "conflicting transactional.id settings",
        ));
    }
    let mut result = ClientConfig::new();
    for (k, v) in config {
        result.set(k, v);
    }
    if result.get("transaction.timeout.ms").is_none() {
        result.set("transaction.timeout.ms", "60000");
    }
    result
        .set("transactional.id", id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("allow.auto.create.topics", "false")
        .set(
            "message.timeout.ms",
            options.timeout.as_millis().to_string(),
        )
        .set(
            "queue.buffering.max.kbytes",
            options.max_batch_bytes.div_ceil(1024).to_string(),
        )
        .set(
            "queue.buffering.max.messages",
            options.max_batch_messages.to_string(),
        );
    Ok(result)
}
fn validate_batch(
    topic: &str,
    messages: &[NewMessage],
    options: &TransactionOptions,
) -> Result<()> {
    if topic.is_empty() || topic.contains('\0') || messages.len() > options.max_batch_messages {
        return Err(error(
            ErrorKind::Invalid,
            "invalid topic or too many messages",
        ));
    }
    let mut bytes = 0usize;
    for message in messages {
        if message.partition.is_some_and(|p| p < 0)
            || message.timestamp_ms.is_some_and(|t| t < 0)
            || message.headers.iter().any(|(k, _)| k.contains('\0'))
        {
            return Err(error(
                ErrorKind::Invalid,
                "invalid partition, timestamp, or header",
            ));
        }
        for size in [
            message.key.as_ref().map_or(0, Vec::len),
            message.value.as_ref().map_or(0, Vec::len),
        ]
        .into_iter()
        .chain(
            message
                .headers
                .iter()
                .flat_map(|(k, v)| [k.len(), v.as_ref().map_or(0, Vec::len)]),
        ) {
            bytes = bytes
                .checked_add(size)
                .filter(|n| *n <= options.max_batch_bytes)
                .ok_or_else(|| error(ErrorKind::Invalid, "batch exceeds max_batch_bytes"))?;
        }
    }
    Ok(())
}

struct Failure {
    kind: ErrorKind,
    message: String,
    fatal: bool,
    retriable: bool,
    abort_required: bool,
}
impl Failure {
    fn operation(self, unknown: bool) -> OperationError {
        // Fencing/authentication errors remain actionable even if raised during commit.
        let kind = if unknown && !self.fatal {
            ErrorKind::UnknownOutcome
        } else {
            self.kind
        };
        error(kind, self.message)
    }
}
fn error(kind: ErrorKind, message: impl Into<String>) -> OperationError {
    OperationError::Detailed {
        kind,
        message: message.into(),
        retry_safe: false,
    }
}
fn failure(e: KafkaError) -> Failure {
    let code = e.rdkafka_error_code();
    let kind = if matches!(
        &e,
        KafkaError::ClientConfig(..) | KafkaError::ClientCreation(..) | KafkaError::Nul(_)
    ) {
        ErrorKind::Invalid
    } else {
        match code {
            Some(
                RDKafkaErrorCode::Fenced
                | RDKafkaErrorCode::ProducerFenced
                | RDKafkaErrorCode::InvalidProducerEpoch,
            ) => ErrorKind::Conflict,
            Some(
                RDKafkaErrorCode::Authentication
                | RDKafkaErrorCode::SaslAuthenticationFailed
                | RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::ClusterAuthorizationFailed
                | RDKafkaErrorCode::TransactionalIdAuthorizationFailed,
            ) => ErrorKind::PermissionDenied,
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => ErrorKind::NotFound,
            Some(
                RDKafkaErrorCode::MessageTimedOut
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::TimedOutQueue,
            ) => ErrorKind::Timeout,
            _ => ErrorKind::Unavailable,
        }
    };
    let (fatal, retriable, abort_required) = match &e {
        KafkaError::Transaction(e) => (e.is_fatal(), e.is_retriable(), e.txn_requires_abort()),
        _ => (
            matches!(kind, ErrorKind::Conflict | ErrorKind::PermissionDenied),
            false,
            true,
        ),
    };
    Failure {
        kind,
        message: e.to_string(),
        fatal,
        retriable,
        abort_required,
    }
}

trait Driver: Send {
    fn begin(&mut self) -> std::result::Result<(), Failure>;
    fn produce(
        &mut self,
        topic: &str,
        messages: &[NewMessage],
    ) -> std::result::Result<Vec<MessageOffset>, Failure>;
    fn commit(&mut self) -> std::result::Result<(), Failure>;
    fn abort(&mut self) -> std::result::Result<(), Failure>;
}
struct NativeDriver {
    producer: FutureProducer<DefaultClientContext, NaiveRuntime>,
    timeout: Duration,
}
impl NativeDriver {
    fn error(&self, error: KafkaError) -> Failure {
        if let Some((code, message)) = self.producer.client().fatal_error() {
            let mut result = failure(KafkaError::MessageProduction(code));
            result.message = message;
            result.fatal = true;
            result
        } else {
            failure(error)
        }
    }
}
impl Driver for NativeDriver {
    fn begin(&mut self) -> std::result::Result<(), Failure> {
        self.producer.begin_transaction().map_err(|e| self.error(e))
    }
    fn produce(
        &mut self,
        topic: &str,
        messages: &[NewMessage],
    ) -> std::result::Result<Vec<MessageOffset>, Failure> {
        let metadata = self
            .producer
            .client()
            .fetch_metadata(Some(topic), self.timeout)
            .map_err(|e| self.error(e))?;
        let found = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| {
                failure(KafkaError::MetadataFetch(
                    RDKafkaErrorCode::UnknownTopicOrPartition,
                ))
            })?;
        if let Some(code) = found.error() {
            return Err(failure(KafkaError::MetadataFetch(code.into())));
        }
        let mut pending = Vec::with_capacity(messages.len());
        for message in messages {
            pending.push(
                self.producer
                    .send_result(message_record(topic, message))
                    .map_err(|(e, _)| self.error(e))?,
            );
        }
        let mut offsets = Vec::with_capacity(pending.len());
        for delivery in pending {
            match futures_executor::block_on(delivery) {
                Ok(Ok(d)) => offsets.push(MessageOffset {
                    partition: d.partition,
                    offset: d.offset,
                }),
                Ok(Err((e, _))) => return Err(self.error(e)),
                Err(_) => {
                    return Err(Failure {
                        kind: ErrorKind::Unavailable,
                        message: "producer closed before delivery".into(),
                        fatal: true,
                        retriable: false,
                        abort_required: false,
                    })
                }
            }
        }
        Ok(offsets)
    }
    fn commit(&mut self) -> std::result::Result<(), Failure> {
        self.producer
            .commit_transaction(self.timeout)
            .map_err(|e| self.error(e))
    }
    fn abort(&mut self) -> std::result::Result<(), Failure> {
        self.producer
            .abort_transaction(self.timeout)
            .map_err(|e| self.error(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    type Steps = Arc<Mutex<VecDeque<(&'static str, std::result::Result<(), Failure>)>>>;
    struct Script(Steps);
    impl Script {
        fn call(&self, method: &str) -> std::result::Result<(), Failure> {
            let (expected, result) = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected driver call");
            assert_eq!(method, expected);
            result
        }
    }
    impl Driver for Script {
        fn begin(&mut self) -> std::result::Result<(), Failure> {
            self.call("begin")
        }
        fn produce(
            &mut self,
            _: &str,
            _: &[NewMessage],
        ) -> std::result::Result<Vec<MessageOffset>, Failure> {
            self.call("produce").map(|()| {
                vec![MessageOffset {
                    partition: 0,
                    offset: 3,
                }]
            })
        }
        fn commit(&mut self) -> std::result::Result<(), Failure> {
            self.call("commit")
        }
        fn abort(&mut self) -> std::result::Result<(), Failure> {
            self.call("abort")
        }
    }
    fn scripted(
        steps: Vec<(&'static str, std::result::Result<(), Failure>)>,
    ) -> (TransactionalProducer, Steps) {
        let steps = Arc::new(Mutex::new(steps.into()));
        (
            TransactionalProducer {
                driver: Some(Box::new(Script(steps.clone()))),
                state: TransactionState::Ready,
                options: TransactionOptions::default(),
            },
            steps,
        )
    }
    fn timeout() -> Failure {
        Failure {
            kind: ErrorKind::Timeout,
            message: "timeout".into(),
            fatal: false,
            retriable: true,
            abort_required: false,
        }
    }
    fn message() -> Vec<NewMessage> {
        vec![NewMessage {
            value: Some(b"data".to_vec()),
            ..Default::default()
        }]
    }

    #[test]
    fn uncertain_commit_only_retries_the_same_commit() {
        let (mut p, steps) = scripted(vec![
            ("begin", Ok(())),
            ("produce", Ok(())),
            ("commit", Err(timeout())),
            ("commit", Ok(())),
            ("begin", Ok(())),
            ("abort", Ok(())),
        ]);
        p.begin().unwrap();
        p.produce("data", message()).unwrap();
        let err = p.commit().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::UnknownOutcome);
        assert!(!err.retry_safe());
        assert_eq!(p.state(), TransactionState::CommitPending);
        assert!(p.produce("data", message()).is_err());
        assert!(p.begin().is_err());
        assert!(p.abort().is_err());
        assert!(p.close().is_err());
        p.commit().unwrap();
        p.begin().unwrap();
        p.close().unwrap();
        assert!(steps.lock().unwrap().is_empty());
    }
    #[test]
    fn failed_batch_requires_abort_and_abort_timeout_blocks_reuse() {
        let (mut p, steps) = scripted(vec![
            ("begin", Ok(())),
            ("produce", Err(timeout())),
            ("abort", Err(timeout())),
            ("abort", Ok(())),
            ("begin", Ok(())),
            ("commit", Ok(())),
        ]);
        p.begin().unwrap();
        assert!(p.produce("data", message()).is_err());
        assert_eq!(p.state(), TransactionState::AbortRequired);
        assert!(p.commit().is_err());
        assert!(p.abort().is_err());
        assert_eq!(p.state(), TransactionState::AbortPending);
        assert!(p.begin().is_err());
        assert!(p.produce("data", message()).is_err());
        p.abort().unwrap();
        p.begin().unwrap();
        p.commit().unwrap();
        p.close().unwrap();
        assert!(steps.lock().unwrap().is_empty());
    }
    #[test]
    fn fencing_is_terminal_and_drop_aborts_only_unfinished_work() {
        let fenced = failure(KafkaError::MessageProduction(RDKafkaErrorCode::Fenced));
        let (mut p, steps) = scripted(vec![("begin", Ok(())), ("produce", Err(fenced))]);
        p.begin().unwrap();
        assert_eq!(
            p.produce("data", message()).unwrap_err().kind(),
            ErrorKind::Conflict
        );
        assert_eq!(p.state(), TransactionState::Failed);
        assert!(p.begin().is_err());
        p.close().unwrap();
        assert!(steps.lock().unwrap().is_empty());
        let (mut p, steps) = scripted(vec![("begin", Ok(())), ("abort", Ok(()))]);
        p.begin().unwrap();
        drop(p);
        assert!(steps.lock().unwrap().is_empty());
    }
    #[test]
    fn invalid_batches_leave_active_transaction_usable() {
        let (mut p, steps) = scripted(vec![
            ("begin", Ok(())),
            ("produce", Ok(())),
            ("commit", Ok(())),
        ]);
        p.options.max_batch_bytes = 4;
        p.options.max_batch_messages = 1;
        p.begin().unwrap();
        assert!(p
            .produce(
                "data",
                vec![NewMessage {
                    value: Some(vec![0; 5]),
                    ..Default::default()
                }]
            )
            .is_err());
        assert!(p
            .produce("data", vec![NewMessage::default(), NewMessage::default()])
            .is_err());
        assert!(p
            .produce(
                "data",
                vec![NewMessage {
                    partition: Some(-1),
                    ..Default::default()
                }]
            )
            .is_err());
        assert_eq!(p.state(), TransactionState::Active);
        p.produce("data", message()).unwrap();
        p.commit().unwrap();
        assert!(steps.lock().unwrap().is_empty());
    }
    #[test]
    fn configuration_forces_transaction_safety_and_checks_limits() {
        let config = HashMap::from([
            ("enable.idempotence".into(), "false".into()),
            ("acks".into(), "0".into()),
        ]);
        let built = producer_config(&config, "writer", &TransactionOptions::default()).unwrap();
        assert_eq!(built.get("enable.idempotence"), Some("true"));
        assert_eq!(built.get("acks"), Some("all"));
        assert_eq!(built.get("transactional.id"), Some("writer"));
        assert!(producer_config(&config, "", &TransactionOptions::default()).is_err());
        assert!(producer_config(
            &config,
            "writer",
            &TransactionOptions {
                timeout: Duration::ZERO,
                ..Default::default()
            }
        )
        .is_err());
        assert!(producer_config(
            &HashMap::from([("transactional.id".into(), "other".into())]),
            "writer",
            &TransactionOptions::default()
        )
        .is_err());
    }
    #[test]
    fn abort_required_commit_and_fatal_commit_never_replay_messages() {
        let mut abortable = timeout();
        abortable.abort_required = true;
        let (mut p, steps) = scripted(vec![
            ("begin", Ok(())),
            ("commit", Err(abortable)),
            ("abort", Ok(())),
        ]);
        p.begin().unwrap();
        assert_eq!(p.commit().unwrap_err().kind(), ErrorKind::Timeout);
        assert_eq!(p.state(), TransactionState::AbortRequired);
        p.close().unwrap();
        assert!(steps.lock().unwrap().is_empty());
        let (mut p, steps) = scripted(vec![
            ("begin", Ok(())),
            (
                "commit",
                Err(failure(KafkaError::MessageProduction(
                    RDKafkaErrorCode::Fenced,
                ))),
            ),
        ]);
        p.begin().unwrap();
        assert_eq!(p.commit().unwrap_err().kind(), ErrorKind::Conflict);
        assert_eq!(p.state(), TransactionState::Failed);
        p.close().unwrap();
        assert!(steps.lock().unwrap().is_empty());
    }
}
