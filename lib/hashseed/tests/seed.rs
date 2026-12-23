use std::collections::hash_map::DefaultHasher;
use std::hash::{BuildHasher, BuildHasherDefault};

#[test]
fn every_map_hashes_with_the_one_random_seed() {
    let first = sr_hashseed::state().hash_one("key");
    let fixed = BuildHasherDefault::<DefaultHasher>::default().hash_one("key");
    assert_ne!(first, fixed, "not the fixed seed");
    let mut map = sr_hashseed::map::<&str, u8>();
    let mut set = sr_hashseed::set::<&str>();
    assert_eq!(map.insert("key", 1), None);
    assert!(set.insert("key"));
    assert_eq!(map.hasher().hash_one("key"), first, "map");
    assert_eq!(set.hasher().hash_one("key"), first, "set");
    assert_eq!(map.get("key"), Some(&1));
}
