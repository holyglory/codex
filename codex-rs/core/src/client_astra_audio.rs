use super::AstraAudioProbe;
use super::CodexAuth;
use super::CodexResponsesMetadata;
use super::CodexResponsesRequestKind;
use super::ModelClient;
use crate::context::ContextualUserFragment;
use codex_extension_api::ExtensionData;
use codex_protocol::models::ResponseItem;

impl AstraAudioProbe {
    /// Mark the first sampling request of a turn. Retries and account switches keep
    /// the request store until generation succeeds, then the next tool step gets a new one.
    pub(crate) fn start_sampling(turn: &ExtensionData, request: &ExtensionData) {
        if turn.insert_if(Self, |previous| previous.is_none()) {
            request.insert(Self);
        }
    }
}

impl ModelClient {
    pub(super) fn astra_probe_eligible(
        &self,
        auth: Option<&CodexAuth>,
        metadata: &CodexResponsesMetadata,
        model: &str,
    ) -> bool {
        model == "gpt-6.3-astra"
            && matches!(metadata.request_kind, Some(CodexResponsesRequestKind::Turn))
            && self.uses_codex_backend(auth)
            && self.tracks_model_capacity(auth, metadata)
    }

    /// Append to the outgoing frame after selecting any WebSocket delta.
    pub(super) fn append_astra_audio(
        &self,
        auth: Option<&CodexAuth>,
        metadata: &CodexResponsesMetadata,
        model: &str,
        input: &mut Vec<ResponseItem>,
    ) -> bool {
        if self.astra_probe_eligible(auth, metadata, model)
            && metadata.request_store().get::<AstraAudioProbe>().is_some()
        {
            let mut item = ContextualUserFragment::into(AstraAudioProbe);
            item.clear_internal_chat_message_metadata_passthrough();
            input.push(item);
            return true;
        }
        false
    }
}
