use super::ContextualUserFragment;
use codex_protocol::models::AudioReference;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use std::sync::LazyLock;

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
        // Generate a single canonical RIFF/WAVE containing 200 ms of mono PCM16 silence.
        static SILENCE: LazyLock<String> = LazyLock::new(|| {
            const SAMPLE_RATE: u32 = 8_000;
            const DATA_BYTES: u32 = SAMPLE_RATE * 200 / 1_000 * 2;
            let mut wav = Vec::with_capacity(44 + DATA_BYTES as usize);
            wav.extend(b"RIFF");
            wav.extend((36 + DATA_BYTES).to_le_bytes());
            wav.extend(b"WAVEfmt ");
            wav.extend(16_u32.to_le_bytes()); // Format chunk length.
            wav.extend(1_u16.to_le_bytes()); // PCM.
            wav.extend(1_u16.to_le_bytes()); // One channel.
            wav.extend(SAMPLE_RATE.to_le_bytes());
            wav.extend((SAMPLE_RATE * 2).to_le_bytes());
            wav.extend(2_u16.to_le_bytes()); // Block alignment.
            wav.extend(16_u16.to_le_bytes()); // Bits per sample.
            wav.extend(b"data");
            wav.extend(DATA_BYTES.to_le_bytes());
            wav.resize(44 + DATA_BYTES as usize, /*value*/ 0);
            codex_utils_audio::audio_data_url("audio/wav", &wav)
        });
        ContentItem::InputAudio {
            audio: AudioReference::Inline {
                audio_url: SILENCE.clone(),
            },
        }
    }
}
