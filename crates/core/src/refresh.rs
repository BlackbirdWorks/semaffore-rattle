//! Refreshes that clients ask for. Only the map of where each flag set lives is here so far.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::swap::Swap;

/// Where each flag set lives: the index of the place that holds its flag set file. The loader writes it after every
/// pass.
#[derive(Debug, Default)]
pub struct PlaceMap(Swap<BTreeMap<String, usize>>);

impl PlaceMap {
    /// Replace the map.
    pub fn replace(&self, map: BTreeMap<String, usize>) {
        self.0.store(Arc::new(map));
    }

    /// The places of the named flag sets, each once, in order. A name that no place holds is left out.
    #[must_use]
    pub fn of(&self, names: &[String]) -> Vec<usize> {
        let map = self.0.load();
        let mut places: Vec<usize> = names.iter().filter_map(|n| map.get(n).copied()).collect();
        places.sort_unstable();
        places.dedup();
        places
    }
}
