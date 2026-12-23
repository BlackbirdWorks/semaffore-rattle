//! The swapped value.
use std::sync::Arc;

use sr_core::swap::Swap;

#[test]
fn a_reader_keeps_the_value_it_loaded() {
    let swap = Swap::from_pointee(1_u32);
    let before = swap.load();
    swap.store(Arc::new(2));
    assert_eq!((*before, *swap.load()), (1, 2));
    assert_eq!(*swap.swap(Arc::new(3)), 2);
    assert_eq!(*Swap::<u32>::default().load(), 0);
}

#[test]
fn compare_and_swap_replaces_only_the_same_arc() {
    let swap = Swap::from_pointee(1_u32);
    let current = swap.load();
    assert_eq!(*swap.compare_and_swap(&Arc::new(1), Arc::new(9)), 1);
    assert_eq!(*swap.load(), 1, "an equal value in another Arc is not it");
    assert_eq!(*swap.compare_and_swap(&current, Arc::new(2)), 1);
    assert_eq!(*swap.load(), 2);
}

#[test]
fn rcu_builds_on_the_old_value() {
    let swap = Swap::from_pointee(1_u32);
    assert_eq!(*swap.rcu(|old| old.saturating_add(1)), 1);
    assert_eq!(*swap.load(), 2);
}
