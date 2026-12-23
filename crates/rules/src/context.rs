//! The evaluation context as queries read it.

use sr_json::Map;

/// What a query reads: the custom attributes, the targeting key and the anonymous flag. The names `key` and
/// `targetingKey` give the targeting key, and `anonymous` the flag, whatever the attributes hold.
#[derive(Debug, Clone, Copy)]
pub struct EvalContext<'a> {
    /// Custom attributes.
    pub attributes: &'a Map,
    /// Targeting key.
    pub key: &'a str,
    /// Anonymous flag.
    pub anonymous: bool,
}

impl<'a> EvalContext<'a> {
    /// A context.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_rules::EvalContext;
    /// use sr_json::Map;
    ///
    /// let attrs = Map::new();
    /// let ctx = EvalContext::new(&attrs, "user-1", false);
    /// assert_eq!(ctx.key, "user-1");
    /// assert!(!ctx.anonymous);
    /// ```
    #[must_use]
    pub const fn new(attributes: &'a Map, key: &'a str, anonymous: bool) -> Self {
        Self {
            attributes,
            key,
            anonymous,
        }
    }
}
