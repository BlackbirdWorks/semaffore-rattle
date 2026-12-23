//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use crate::date::UtcTime;
use crate::de::{self, list, named, optional, read_enum, read_struct, De, ReadError, Values};
use crate::error::ConfigError;
use crate::scalar::date;
use crate::segments::{Header, SegmentsDocument};
use crate::value::Value;
mod events;
pub(crate) mod yamltree;

pub use yamltree::UnknownKeys;

/// What a rule does when its query fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnError {
    /// Skip the rule.
    Skip,
    /// Count it as a match.
    Match,
}

/// One end of a progressive rollout.
#[derive(Debug, Clone, PartialEq)]
pub struct ProgressiveRolloutStep {
    /// Variation reached.
    pub variation: Option<String>,
    /// Percentage reached.
    pub percentage: Option<f64>,
    /// Date reached.
    pub date: Option<UtcTime>,
}

/// A rule ramped from an initial to an end step.
#[derive(Debug, Clone, PartialEq)]
pub struct ProgressiveRollout {
    /// Start.
    pub initial: Option<ProgressiveRolloutStep>,
    /// End.
    pub end: Option<ProgressiveRolloutStep>,
}

/// A targeting rule or the default rule.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Rule {
    /// Name.
    pub name: Option<String>,
    /// Query in the rule language, kept as text until the parser exists.
    pub query: Option<String>,
    /// Fixed variation.
    pub variation: Option<String>,
    /// Percentages by variation.
    pub percentage: Option<BTreeMap<String, f64>>,
    /// Progressive rollout.
    pub progressive_rollout: Option<Box<ProgressiveRollout>>,
    /// Disabled rule.
    pub disable: Option<bool>,
    /// Query failure behaviour.
    pub on_error: Option<OnError>,
}

/// A time window for an experiment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Experimentation {
    /// Start.
    pub start: Option<UtcTime>,
    /// End.
    pub end: Option<UtcTime>,
}

/// Fields of a flag changed at a date.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ScheduledStep {
    /// When it applies.
    pub date: Option<UtcTime>,
    /// Track events.
    pub track_events: Option<bool>,
    /// Disable.
    pub disable: Option<bool>,
    /// Version.
    pub version: Option<String>,
    /// Variations (flag values, free by nature).
    pub variations: Option<Variations>,
    /// Targeting.
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    pub bucketing_key: Option<String>,
    /// Default rule.
    pub default_rule: Option<Rule>,
    /// A step cannot change the span attributes of a flag: one that has the block is refused.
    pub span_attributes: Option<FlagSpanAttributes>,
    /// Experimentation.
    pub experimentation: Option<Experimentation>,
    /// Metadata (user data by nature).
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// Span attributes a flag adds.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlagSpanAttributes {
    /// Request headers.
    pub request_headers: Vec<String>,
    /// Metadata keys.
    pub flag_metadata: Vec<String>,
}

/// One flag.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Flag {
    /// Track events.
    pub track_events: Option<bool>,
    /// Disabled flag.
    pub disable: Option<bool>,
    /// Version.
    pub version: Option<String>,
    /// Converter.
    pub converter: Option<String>,
    /// Variation values by name (flag values, free by nature).
    variations: Option<Variations>,
    /// Targeting rules.
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    pub bucketing_key: Option<String>,
    /// Default rule.
    pub default_rule: Option<Rule>,
    /// Scheduled steps.
    pub scheduled_rollout: Option<Vec<ScheduledStep>>,
    /// Experimentation window.
    pub experimentation: Option<Experimentation>,
    /// Metadata (user data by nature).
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Span attributes.
    pub span_attributes: Option<FlagSpanAttributes>,
}

impl Flag {
    /// The variation values by name; `None` for a flag that writes none.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::Flags;
    ///
    /// let flags = Flags::from_yaml("f: {variations: {a: 1}}")?;
    /// let variations = flags.0.get("f").and_then(|flag| flag.variations());
    /// assert!(variations.is_some_and(|all| all.contains_key("a")));
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    #[must_use]
    pub const fn variations(&self) -> Option<&Variations> {
        self.variations.as_ref()
    }

    /// Set the variations that `changed` names; the other ones stay (a step of a scheduled rollout).
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::Flags;
    ///
    /// let flags = Flags::from_yaml("f: {variations: {a: 1}}\ng: {variations: {b: 2}}")?;
    /// let mut flag = flags.0["f"].clone();
    /// if let Some(changed) = flags.0["g"].variations() {
    ///     flag.overlay_variations(changed);
    /// }
    /// assert_eq!(flag.variations().map(|all| all.len()), Some(2));
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    pub fn overlay_variations(&mut self, changed: &Variations) {
        let held = self.variations.take().unwrap_or_default();
        let mut merged: BTreeMap<String, Value> = Vec::from(held.0).into_iter().collect();
        merged.extend(changed.0.iter().cloned());
        self.variations = Some(merged.into());
    }
}

/// The variations of a flag or a step: variation values by name, in the order of the names. Held as one list of the
/// size of its entries: a map takes room for eleven of them in each flag.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
///
/// use sr_config::Variations;
///
/// let variations = Variations::from(BTreeMap::from([("on".to_owned(), true.into())]));
/// assert_eq!(variations.get("on").and_then(|value| value.as_bool()), Some(true));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Variations(Box<[(String, Value)]>);

impl Variations {
    /// The value of a variation.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self
            .0
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()?;
        self.0.get(at).map(|(_, value)| value)
    }

    /// Whether a variation has this name.
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Names and values, in the order of the names.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// The values, in the order of the names.
    pub fn values(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().map(|(_, value)| value)
    }

    /// How many variations there are.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there is none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<BTreeMap<String, Value>> for Variations {
    fn from(map: BTreeMap<String, Value>) -> Self {
        // the order and the unique names of the map are what `get` searches by
        Self(map.into_iter().collect())
    }
}

/// A flag file: flag key to flag, no header. Keys keep their source text (`on`, `123`, `2024-01-01`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Flags(pub BTreeMap<String, Flag>);

impl Flags {
    /// Read a YAML flag file.
    ///
    /// # Errors
    /// A YAML error when the text does not fit the model.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::Flags;
    ///
    /// let flags = Flags::from_yaml("f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")?;
    /// assert!(flags.0.contains_key("f"));
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        Self::from_yaml_noting(text).map(|(flags, _)| flags)
    }

    /// As [`Flags::from_yaml`], with the keys that no flag field knows ([`UnknownKeys`]: their number and the first
    /// paths, as `flag.targeting[0].key`, never a value). Such a key is not an error: the file is served without it.
    ///
    /// # Errors
    /// A YAML error when the text does not fit the model.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::Flags;
    ///
    /// let text = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  extra: 1\n";
    /// let (flags, unknown) = Flags::from_yaml_noting(text)?;
    /// assert!(flags.0.contains_key("f"));
    /// assert_eq!(unknown.count(), 1);
    /// assert_eq!(unknown.paths(), ["f.extra"]);
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        let (flags, unknown) = read_noting(text, |node| flags_of(node))?;
        // the reader inserts one by one, which leaves the map nodes half empty; a collect fills them
        let flags = flags.map_or_else(BTreeMap::new, |flags| flags.into_iter().collect());
        Ok((Self(flags), unknown))
    }
}

/// Read `T` from the first document of `text`, and the keys no field of `T` knows. `None` for a text without a
/// document.
fn read_noting<T>(
    text: &str,
    typed: impl FnOnce(yamltree::Reader<'_>) -> Result<T, ReadError>,
) -> Result<(Option<T>, UnknownKeys), ConfigError> {
    // semaphore reads a JSON text with its JSON reader before its YAML reader, and the first refuses numbers out of range
    if yamltree::is_json(text) {
        yamltree::Tree::parse_json(text)?;
    }
    let tree = yamltree::Tree::parse(text)?;
    let doc = yamltree::read(&tree, typed)?;
    Ok((doc, tree.unknown_keys()))
}

/// Stands for a byte order mark in front of a line: the last private-use character.
const STAND_IN: &str = "\u{10fffd}";

impl SegmentsDocument {
    /// The segments file read as a flag file is: one reading of the text for the typed fields, the merge keys and the
    /// unknown keys. It lives here because the reader is private to this module.
    pub(crate) fn read_document(
        text: &str,
    ) -> Result<(Option<Self>, UnknownKeys, Header), ConfigError> {
        let parsed = if yamltree::is_json(text) {
            yamltree::Tree::parse_json(text)
        } else {
            yamltree::Tree::parse(text)
        };
        // `yaml.v3` reads a byte order mark in front of a later line as the start of its first word; `libyaml` skips it
        // and then refuses the indentation. A private-use character stands for it, only where the text did not read and
        // does not hold that character itself, and the values read get their mark back.
        let mut tree = parsed.or_else(|error| {
            if !text.contains("\n\u{feff}") || text.contains(STAND_IN) {
                return Err(error);
            }
            let marked = text.replace("\n\u{feff}", &format!("\n{STAND_IN}"));
            let mut tree = yamltree::Tree::parse(&marked).map_err(|_| error)?;
            tree.restore(STAND_IN, "\u{feff}");
            Ok(tree)
        })?;
        // semaphore walks a mapping or list tagged `!!null` as any other one
        tree.keep_tagged_null_collections();
        let doc = yamltree::read(&tree, |node| crate::segments::document(node))?;
        let header = tree.written_at_root(["apiVersion", "kind"]);
        Ok((doc, tree.unknown_keys(), header))
    }
}

fn flags_of<D: De>(node: D) -> Result<BTreeMap<String, Flag>, ReadError> {
    named(node, Values::Plain, flag)
}

fn text<D: De>(node: D) -> Result<Option<String>, ReadError> {
    optional(node, D::string)
}

fn switch<D: De>(node: D) -> Result<Option<bool>, ReadError> {
    optional(node, D::boolean)
}

fn when<D: De>(node: D) -> Result<Option<UtcTime>, ReadError> {
    optional(node, date)
}

fn texts<D: De>(node: D) -> Result<Vec<String>, ReadError> {
    list(node, D::string)
}

/// The rules of a list: a null item is no rule (the list of semaphore keeps no zero rule for it, a flag whose only rule is
/// null has no rules).
fn rules<D: De>(node: D) -> Result<Option<Vec<Rule>>, ReadError> {
    let items = optional(node, |node| list(node, |item| optional(item, rule)))?;
    Ok(items.map(|items| {
        let mut rules: Vec<Rule> = items.into_iter().flatten().collect();
        // kept as long as the flag is served: one rule must not hold the room of four
        rules.shrink_to_fit();
        rules
    }))
}

/// The variations of a flag: each value is read as a variation value.
fn variations<D: De>(node: D) -> Result<Option<Variations>, ReadError> {
    let values = optional(node, |node| named(node, Values::Variation, de::value))?;
    Ok(values.map(Variations::from))
}

/// The metadata of a flag or a step: a timestamp is no string.
fn metadata_values<D: De>(node: D) -> Result<Option<BTreeMap<String, Value>>, ReadError> {
    optional(node, |node| named(node, Values::Metadata, de::value))
}

fn on_error<D: De>(node: D) -> Result<OnError, ReadError> {
    read_enum(
        node,
        "OnError",
        &[("skip", OnError::Skip), ("match", OnError::Match)],
    )
}

/// Read a [`ProgressiveRolloutStep`].
pub(crate) fn step<D: De>(node: D) -> Result<ProgressiveRolloutStep, ReadError> {
    let mut out = ProgressiveRolloutStep {
        variation: Default::default(),
        percentage: Default::default(),
        date: Default::default(),
    };
    read_struct(
        node,
        "ProgressiveRolloutStep",
        &[("variation", true), ("percentage", true), ("date", true)],
        false,
        |at, value| {
            match at {
                0 => out.variation = text(value)?,
                1 => out.percentage = optional(value, D::float)?,
                _ => out.date = when(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`ProgressiveRollout`].
pub(crate) fn progressive<D: De>(node: D) -> Result<ProgressiveRollout, ReadError> {
    let mut out = ProgressiveRollout {
        initial: Default::default(),
        end: Default::default(),
    };
    read_struct(
        node,
        "ProgressiveRollout",
        &[("initial", true), ("end", true)],
        false,
        |at, value| {
            match at {
                0 => out.initial = optional(value, step)?,
                _ => out.end = optional(value, step)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`Rule`].
pub(crate) fn rule<D: De>(node: D) -> Result<Rule, ReadError> {
    let mut out = Rule {
        name: Default::default(),
        query: Default::default(),
        variation: Default::default(),
        percentage: Default::default(),
        progressive_rollout: Default::default(),
        disable: Default::default(),
        on_error: Default::default(),
    };
    read_struct(
        node,
        "Rule",
        &[
            ("name", true),
            ("query", true),
            ("variation", true),
            ("percentage", true),
            ("progressiveRollout", true),
            ("disable", true),
            ("onError", true),
        ],
        false,
        |at, value| {
            match at {
                0 => out.name = text(value)?,
                1 => out.query = text(value)?,
                2 => out.variation = text(value)?,
                3 => out.percentage = optional(value, |node| named(node, Values::Plain, D::float))?,
                4 => out.progressive_rollout = optional(value, progressive)?.map(Box::new),
                5 => out.disable = switch(value)?,
                _ => out.on_error = optional(value, on_error)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`Experimentation`].
pub(crate) fn experimentation<D: De>(node: D) -> Result<Experimentation, ReadError> {
    let mut out = Experimentation {
        start: Default::default(),
        end: Default::default(),
    };
    read_struct(
        node,
        "Experimentation",
        &[("start", true), ("end", true)],
        false,
        |at, value| {
            match at {
                0 => out.start = when(value)?,
                _ => out.end = when(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`FlagSpanAttributes`].
pub(crate) fn span_attributes<D: De>(node: D) -> Result<FlagSpanAttributes, ReadError> {
    let mut out = FlagSpanAttributes {
        request_headers: Default::default(),
        flag_metadata: Default::default(),
    };
    read_struct(
        node,
        "FlagSpanAttributes",
        &[("requestHeaders", true), ("flagMetadata", true)],
        false,
        |at, value| {
            match at {
                0 => out.request_headers = texts(value)?,
                _ => out.flag_metadata = texts(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`ScheduledStep`].
pub(crate) fn scheduled<D: De>(node: D) -> Result<ScheduledStep, ReadError> {
    let mut out = ScheduledStep {
        date: Default::default(),
        track_events: Default::default(),
        disable: Default::default(),
        version: Default::default(),
        variations: Default::default(),
        targeting: Default::default(),
        bucketing_key: Default::default(),
        default_rule: Default::default(),
        span_attributes: Default::default(),
        experimentation: Default::default(),
        metadata: Default::default(),
    };
    read_struct(
        node,
        "ScheduledStep",
        &[
            ("date", true),
            ("trackEvents", true),
            ("disable", true),
            ("version", true),
            ("variations", true),
            ("targeting", true),
            ("bucketingKey", true),
            ("defaultRule", true),
            ("spanAttributes", true),
            ("experimentation", true),
            ("metadata", true),
        ],
        false,
        |at, value| {
            match at {
                0 => out.date = when(value)?,
                1 => out.track_events = switch(value)?,
                2 => out.disable = switch(value)?,
                3 => out.version = text(value)?,
                4 => out.variations = variations(value)?,
                5 => out.targeting = rules(value)?,
                6 => out.bucketing_key = text(value)?,
                7 => out.default_rule = optional(value, rule)?,
                8 => out.span_attributes = optional(value, span_attributes)?,
                9 => out.experimentation = optional(value, experimentation)?,
                _ => out.metadata = metadata_values(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`Flag`].
pub(crate) fn flag<D: De>(node: D) -> Result<Flag, ReadError> {
    let mut out = Flag {
        track_events: Default::default(),
        disable: Default::default(),
        version: Default::default(),
        converter: Default::default(),
        variations: Default::default(),
        targeting: Default::default(),
        bucketing_key: Default::default(),
        default_rule: Default::default(),
        scheduled_rollout: Default::default(),
        experimentation: Default::default(),
        metadata: Default::default(),
        span_attributes: Default::default(),
    };
    read_struct(
        node,
        "Flag",
        &[
            ("trackEvents", true),
            ("disable", true),
            ("version", true),
            ("converter", true),
            ("variations", true),
            ("targeting", true),
            ("bucketingKey", true),
            ("defaultRule", true),
            ("scheduledRollout", true),
            ("experimentation", true),
            ("metadata", true),
            ("spanAttributes", true),
        ],
        false,
        |at, value| {
            match at {
                0 => out.track_events = switch(value)?,
                1 => out.disable = switch(value)?,
                2 => out.version = text(value)?,
                3 => out.converter = text(value)?,
                4 => out.variations = variations(value)?,
                5 => out.targeting = rules(value)?,
                6 => out.bucketing_key = text(value)?,
                7 => out.default_rule = optional(value, rule)?,
                8 => out.scheduled_rollout = optional(value, |node| list(node, scheduled))?,
                9 => out.experimentation = optional(value, experimentation)?,
                10 => out.metadata = metadata_values(value)?,
                _ => out.span_attributes = optional(value, span_attributes)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}
