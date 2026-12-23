//! The retry quota of the SDK (`aws-smithy-runtime` 1.17.1 `token_bucket.rs` and `strategy/standard.rs`): what keeps
//! a service that fails from being asked again without end.

use std::sync::{Mutex, MutexGuard, PoisonError};

const CAPACITY: u32 = 500;
const COST: u32 = 14;
const THROTTLED_COST: u32 = 5;

#[derive(Debug)]
struct Tokens {
    left: u32,
    /// What the last retry took. The next retry loses it, the next success gives it back.
    held: u32,
}

/// One quota for all the operations of a client.
#[derive(Debug)]
pub struct RetryQuota(Mutex<Tokens>);

impl Default for RetryQuota {
    fn default() -> Self {
        Self(Mutex::new(Tokens {
            left: CAPACITY,
            held: 0,
        }))
    }
}

impl RetryQuota {
    fn tokens(&self) -> MutexGuard<'_, Tokens> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the price of one retry, or says that there is none left.
    #[must_use]
    pub fn take(&self, throttled: bool) -> bool {
        let cost = if throttled { THROTTLED_COST } else { COST };
        let mut tokens = self.tokens();
        let Some(left) = tokens.left.checked_sub(cost) else {
            return false;
        };
        tokens.left = left;
        tokens.held = cost;
        true
    }

    /// An attempt succeeded: the last retry's price comes back, or one token if none is held.
    pub fn succeeded(&self) {
        let mut tokens = self.tokens();
        let back = std::mem::take(&mut tokens.held).max(1);
        tokens.left = tokens.left.saturating_add(back).min(CAPACITY);
    }
}
