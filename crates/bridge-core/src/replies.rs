//! Direct replies, such as "nothing was sent" or which question was answered.
//!
//! Losing one leaves its reader believing the opposite of what happened, so a
//! failed one is tried again, a bounded number of times. That happens in a task
//! of its own: a chat that cannot be reached must not hold up the others.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::sink::{SendFailure, SendFailureKind};

/// The waits between tries. A longer one the server asks for replaces them.
pub const RETRY_DELAYS: &[Duration] = &[
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
];

/// Past this a reply is about something long gone.
const RETRY_AFTER_MAX: Duration = Duration::from_secs(300);

/// How long one try may take.
pub const TRY_TIMEOUT: Duration = Duration::from_secs(15);

/// How long the caller waits for the first try. Usually that is all of it, and
/// replies then keep the order of what they answer.
pub const FIRST_TRY_WAIT: Duration = Duration::from_secs(2);

/// How many replies may be waiting to be tried again. Beyond that each gets a
/// single try.
const MAX_WAITING: usize = 32;

/// Runs the replies of one bridge. Dropping it ends them.
pub struct Replies {
    tasks: Mutex<JoinSet<()>>,
    slots: Arc<Semaphore>,
    delays: &'static [Duration],
}

impl Default for Replies {
    fn default() -> Self {
        Replies::new(RETRY_DELAYS)
    }
}

impl Replies {
    pub fn new(delays: &'static [Duration]) -> Self {
        Replies {
            tasks: Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_WAITING)),
            delays,
        }
    }

    /// Run `reply`, which sends through the [`Tries`] it is given. Returns when
    /// it is done, when its first try failed, or after [`FIRST_TRY_WAIT`],
    /// whichever comes first; the rest goes on in the background.
    pub async fn run<F, Fut>(&self, reply: F)
    where
        F: FnOnce(Tries) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (first, tried) = oneshot::channel();
        let slot = self.slots.clone().try_acquire_owned().ok();
        let tries = Tries {
            delays: if slot.is_some() { self.delays } else { &[] },
            first: Some(first),
            _slot: slot,
        };
        let task = reply(tries);
        {
            let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
            while tasks.try_join_next().is_some() {}
            tasks.spawn(task);
        }
        let _ = timeout(FIRST_TRY_WAIT, tried).await;
    }
}

/// The tries one reply has. Hold it until the reply is done with.
pub struct Tries {
    delays: &'static [Duration],
    /// Dropped when the caller need not wait any longer.
    first: Option<oneshot::Sender<()>>,
    _slot: Option<OwnedSemaphorePermit>,
}

impl Tries {
    /// Send until it works, the request is refused, or the tries are used up.
    /// A try that timed out may have worked, so this can send twice.
    pub async fn send<R, Fut>(&mut self, attempt: impl FnMut() -> Fut) -> Result<R>
    where
        Fut: Future<Output = Result<R>>,
    {
        self.send_up_to(usize::MAX, attempt).await
    }

    /// [`send`](Self::send) with at most `tries` tries, for something that is
    /// only worth sending soon. Another send can follow with all of its own.
    pub async fn send_up_to<R, Fut>(
        &mut self,
        tries: usize,
        mut attempt: impl FnMut() -> Fut,
    ) -> Result<R>
    where
        Fut: Future<Output = Result<R>>,
    {
        let mut delays = self.delays.iter().take(tries.saturating_sub(1));
        loop {
            let error = match timeout(TRY_TIMEOUT, attempt()).await {
                Ok(Ok(sent)) => return Ok(sent),
                Ok(Err(error)) => error,
                Err(_) => SendFailure::new(SendFailureKind::Unknown, "it took too long").into(),
            };
            let asked = SendFailure::retry_after_of(&error).unwrap_or_default();
            if SendFailure::kind_of(&error) == SendFailureKind::Rejected || asked > RETRY_AFTER_MAX
            {
                return Err(error);
            }
            let Some(delay) = delays.next() else {
                return Err(error);
            };
            self.first = None;
            tokio::time::sleep(asked.max(*delay)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use tokio::time::Instant;

    type Log = Arc<Mutex<Vec<(u64, &'static str)>>>;

    fn failure(kind: SendFailureKind, retry_after: Option<u64>) -> anyhow::Error {
        let failure = SendFailure::new(kind, "no");
        match retry_after {
            Some(secs) => failure.with_retry_after(Duration::from_secs(secs)).into(),
            None => failure.into(),
        }
    }

    /// Run one reply whose tries end as given, then as successes. Logs when
    /// each was made and how it ended.
    async fn run(replies: &Replies, outcomes: Vec<anyhow::Error>, log: &Log) {
        let start = Instant::now();
        let log = log.clone();
        let outcomes = Arc::new(Mutex::new(VecDeque::from(outcomes)));
        replies
            .run(|mut tries| async move {
                let note = |what| {
                    let at = start.elapsed().as_secs();
                    log.lock().unwrap().push((at, what));
                };
                let sent = tries
                    .send(|| async {
                        note("try");
                        outcomes.lock().unwrap().pop_front().map_or(Ok(()), Err)
                    })
                    .await;
                note(if sent.is_ok() { "sent" } else { "lost" });
            })
            .await;
    }

    async fn tried(outcomes: Vec<anyhow::Error>) -> Vec<(u64, &'static str)> {
        let (replies, log) = (Replies::default(), Log::default());
        run(&replies, outcomes, &log).await;
        tokio::time::sleep(Duration::from_secs(3600)).await;
        log.lock().unwrap().clone()
    }

    use SendFailureKind::{Rejected, Unavailable, Unknown};

    #[tokio::test(start_paused = true)]
    async fn a_failed_reply_is_tried_again_a_bounded_number_of_times() {
        assert_eq!(tried(vec![]).await, [(0, "try"), (0, "sent")]);
        assert_eq!(
            tried(vec![failure(Unknown, None), failure(Unavailable, None)]).await,
            [(0, "try"), (2, "try"), (12, "try"), (12, "sent")]
        );
        let always = (0..20).map(|_| failure(Unknown, None)).collect();
        assert_eq!(
            tried(always).await,
            [
                (0, "try"),
                (2, "try"),
                (12, "try"),
                (42, "try"),
                (102, "try"),
                (102, "lost")
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_is_final_and_a_requested_wait_is_kept() {
        assert_eq!(
            tried(vec![failure(Rejected, None)]).await,
            [(0, "try"), (0, "lost")]
        );
        assert_eq!(
            tried(vec![failure(Unknown, Some(40)), failure(Unknown, Some(1))]).await,
            [(0, "try"), (40, "try"), (50, "try"), (50, "sent")]
        );
        assert_eq!(
            tried(vec![failure(Unknown, Some(301))]).await,
            [(0, "try"), (0, "lost")]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_caller_waits_for_one_try_at_most() {
        let (replies, log) = (Replies::default(), Log::default());
        let start = Instant::now();
        run(&replies, vec![failure(Unknown, Some(60))], &log).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        replies
            .run(|mut tries| async move {
                let never = || std::future::pending::<Result<()>>();
                let _ = tries.send(never).await;
            })
            .await;
        assert_eq!(start.elapsed(), FIRST_TRY_WAIT);
        drop(replies);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(*log.lock().unwrap(), [(0, "try")], "ended with its owner");
    }

    #[tokio::test(start_paused = true)]
    async fn only_so_many_replies_wait_for_another_try() {
        let (replies, log) = (Replies::default(), Log::default());
        for _ in 0..=MAX_WAITING {
            run(&replies, vec![failure(Unknown, None)], &log).await;
        }
        let lost = |log: &Log| {
            let log = log.lock().unwrap();
            log.iter().filter(|(_, what)| *what == "lost").count()
        };
        assert_eq!(lost(&log), 1);
        tokio::time::sleep(Duration::from_secs(5)).await;
        run(&replies, vec![failure(Unknown, None)], &log).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(lost(&log), 1, "slots are given back");
    }
}
