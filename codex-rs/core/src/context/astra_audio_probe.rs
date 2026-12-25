use super::ContextualUserFragment;
use codex_protocol::models::AudioReference;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;

/// A request-only capability check. Never add this clip to conversation history.
pub(crate) struct AstraAudioProbe;

impl ContextualUserFragment for AstraAudioProbe {
    fn role(&self) -> &'static str {
        "user"
    }

    fn content_kind(&self) -> ContentItemKind {
        ContentItemKind("astra.audio_probe".to_string())
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        ("", "")
    }

    fn body(&self) -> ContentItem {
        // A 44-byte, 8 kHz mono PCM16 header with no samples. The expected
        // response is the provider's explicit audio_too_short validation error.
        const EMPTY_WAV: &[u8; 44] =
            b"RIFF\x24\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\0\0\0\0";
        ContentItem::InputAudio {
            audio: AudioReference::Inline {
                audio_url: codex_utils_audio::audio_data_url("audio/wav", EMPTY_WAV),
            },
        }
    }
}
