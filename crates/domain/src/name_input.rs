//! Byte bounds on a name input, checked on its UTF-8 bytes before normalization. Labels are split
//! on `.` only, as the normalizer splits them.

/// The most bytes a name input may have.
pub const MAX_NAME_INPUT_BYTES: usize = 4096;
/// The most bytes one `.`-separated label of a name input may have.
pub const MAX_NAME_INPUT_LABEL_BYTES: usize = 1024;

/// The bound a name input exceeds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NameInputBound {
    Name,
    Label,
}

impl NameInputBound {
    pub const fn message(self) -> &'static str {
        match self {
            Self::Name => "name must be at most 4096 bytes",
            Self::Label => "name label must be at most 1024 bytes",
        }
    }
}

/// The bound `name` exceeds, the whole name first.
pub fn exceeded_name_input_bound(name: &str) -> Option<NameInputBound> {
    if name.len() > MAX_NAME_INPUT_BYTES {
        Some(NameInputBound::Name)
    } else if name
        .split('.')
        .any(|label| label.len() > MAX_NAME_INPUT_LABEL_BYTES)
    {
        Some(NameInputBound::Label)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_state_the_bounds() {
        assert_eq!(
            NameInputBound::Name.message(),
            format!("name must be at most {MAX_NAME_INPUT_BYTES} bytes")
        );
        assert_eq!(
            NameInputBound::Label.message(),
            format!("name label must be at most {MAX_NAME_INPUT_LABEL_BYTES} bytes")
        );
    }

    #[test]
    fn the_name_bound_is_checked_first() {
        let label = "a".repeat(MAX_NAME_INPUT_LABEL_BYTES);
        assert_eq!(exceeded_name_input_bound(&label), None);
        assert_eq!(
            exceeded_name_input_bound(&format!("{label}a")),
            Some(NameInputBound::Label)
        );
        assert_eq!(
            exceeded_name_input_bound(&"a".repeat(MAX_NAME_INPUT_BYTES + 1)),
            Some(NameInputBound::Name)
        );
        assert_eq!(
            exceeded_name_input_bound(&[label.as_str(); 4].join(".")),
            Some(NameInputBound::Name)
        );
    }
}
