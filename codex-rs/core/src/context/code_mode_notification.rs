//! A late Code Mode notification whose calling cell is no longer in the prompt.

use super::ContextualUserFragment;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use codex_protocol::models::input_text;
use codex_utils_string::truncate_middle_with_marker;

pub(crate) struct CodeModeNotification<'a> {
    pub(crate) call_id: &'a str,
    pub(crate) text: &'a str,
}

impl ContextualUserFragment for CodeModeNotification<'_> {
    fn role(&self) -> &'static str {
        "tool"
    }

    fn content_kind(&self) -> ContentItemKind {
        ContentItemKind("code_mode.notification".to_owned())
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        ("", "")
    }

    fn body(&self) -> ContentItem {
        // History already applied the producing cell's output limit. Bound the entire
        // standalone notice as well, including the escaped call ID and omission marker.
        const MAX_BYTES: usize = 960;
        const MAX_CALL_ID_BYTES: usize = 96;
        let call_id = truncate_middle_with_marker(self.call_id, MAX_CALL_ID_BYTES, "…");
        let header = format!("Delayed exec notify() from call {call_id:?}\n");
        let text = truncate_middle_with_marker(
            self.text,
            MAX_BYTES.saturating_sub(header.len()),
            "… truncated …",
        );
        input_text(format!("{header}{text}"))
    }
}
