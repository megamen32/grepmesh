use serde::Serialize;
use serde_json::{json, Value};

/// Declares the struct, its names and their meaning in one place, so a new
/// capability is one line here.
macro_rules! capabilities {
    ($($name:ident: $meaning:literal,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
        pub(super) struct Capabilities { $(pub $name: bool,)* }

        impl Capabilities {
            pub const NONE: Self = Self { $($name: false,)* };

            pub fn names() -> &'static [&'static str] {
                &[$(stringify!($name),)*]
            }

            /// `None` for a capability nobody has heard of.
            pub fn has(&self, name: &str) -> Option<bool> {
                match name {
                    $(stringify!($name) => Some(self.$name),)*
                    _ => None,
                }
            }

            /// Every capability with its meaning, for people and agents.
            pub fn catalog() -> Value {
                json!({$(stringify!($name): $meaning,)*})
            }
        }
    };
}

capabilities! {
    search: "Answers text queries.",
    read: "Hits carry a locator that opens the full item.",
    write: "Can store new items.",
    history: "Keeps earlier versions of an item.",
    supersede: "Can mark an item as replaced by a newer one.",
    indexed: "Answers from a prebuilt index.",
    live: "Sees current data even when no index has it yet.",
    semantic: "Finds by meaning, not only by words.",
    summary: "Can write an answer with an LLM when summarize is set.",
    external: "The query leaves the owner's own servers.",
    private: "Holds personal data, so only the owner's own access may search it.",
    hosts: "Can be narrowed to chosen hosts and folders.",
    preview: "The console can browse and preview its hits.",
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_values_and_meanings_agree() {
        let some = Capabilities {
            semantic: true,
            ..Capabilities::NONE
        };
        assert_eq!(some.has("semantic"), Some(true));
        assert_eq!(some.has("indexed"), Some(false));
        assert_eq!(some.has("telepathy"), None);
        let (value, catalog) = (json!(some), Capabilities::catalog());
        assert_eq!(
            value.as_object().unwrap().len(),
            Capabilities::names().len()
        );
        for name in Capabilities::names() {
            assert_eq!(value[name].as_bool(), some.has(name));
            assert!(catalog[name].is_string());
        }
    }
}
