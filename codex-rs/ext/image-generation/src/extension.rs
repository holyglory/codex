use std::sync::Arc;

use codex_config::types::ImageGenerationSettings;
use codex_extension_api::ConfigContributor;
use codex_extension_api::ExtensionData;
use codex_extension_api::ExtensionFuture;
use codex_extension_api::ExtensionMetrics;
use codex_extension_api::ExtensionRegistryBuilder;
use codex_extension_api::StepPreparationInput;
use codex_extension_api::ThreadLifecycleContributor;
use codex_extension_api::ThreadOriginator;
use codex_extension_api::ThreadStartInput;
use codex_extension_api::ToolContributor;
use codex_extension_api::ToolExecutor;
use codex_login::AuthManager;
use codex_login::AuthManagerLease;
use codex_model_provider::ProviderAuthContext;
use codex_tools::ToolExposure;
use codex_utils_absolute_path::AbsolutePathBuf;

use crate::backend::CodexImagesBackend;
use crate::tool::ImageGenerationTool;

struct ImageGenerationExtension<C> {
    auth_manager: Arc<AuthManager>,
    config_from_host: Box<dyn Fn(&C) -> ImageGenerationExtensionConfig + Send + Sync>,
}

struct ImageGenerationExtensionConfig {
    settings: ImageGenerationSettings,
    save_root: Option<AbsolutePathBuf>,
}

impl<C: Sync> ThreadLifecycleContributor<C> for ImageGenerationExtension<C> {
    fn on_thread_start<'a>(&'a self, input: ThreadStartInput<'a, C>) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            input
                .thread_store
                .insert((self.config_from_host)(input.config));
        })
    }
}

impl<C> ConfigContributor<C> for ImageGenerationExtension<C> {
    fn on_config_changed(
        &self,
        _session_store: &ExtensionData,
        thread_store: &ExtensionData,
        _previous_config: &C,
        new_config: &C,
    ) {
        thread_store.insert((self.config_from_host)(new_config));
    }
}

impl<C> ToolContributor for ImageGenerationExtension<C> {
    /// Carries the turn's selected account lease into the step that owns tool execution.
    fn prepare_for_step<'a>(&'a self, input: StepPreparationInput<'a>) -> ExtensionFuture<'a, ()> {
        if let Some(lease) = input.turn_store.get::<AuthManagerLease>() {
            input.step_store.insert_arc(lease);
        }
        Box::pin(async {})
    }

    /// Creates the image-generation tool exposed by this installed extension.
    fn tools_for_step(
        &self,
        _session_store: &ExtensionData,
        thread_store: &ExtensionData,
        step_store: &ExtensionData,
    ) -> Vec<Arc<dyn ToolExecutor>> {
        self.tools_with_auth(thread_store, /*auth_lease*/ None)
    }

    /// Creates image generation with the account selected for this sampling step.
    fn tools_for_step(
        &self,
        _session_store: &ExtensionData,
        thread_store: &ExtensionData,
        step_store: &ExtensionData,
    ) -> Vec<Arc<dyn ToolExecutor>> {
        let auth_lease = step_store.get::<AuthManagerLease>();
        self.tools_with_auth(thread_store, auth_lease.as_deref())
    }
}

impl<C> ImageGenerationExtension<C> {
    fn tools_with_auth(
        &self,
        thread_store: &ExtensionData,
        auth_lease: Option<&AuthManagerLease>,
    ) -> Vec<Arc<dyn ToolExecutor>> {
        let Some(config) = thread_store.get::<ImageGenerationExtensionConfig>() else {
            return Vec::new();
        };
        let settings = &config.settings;
        let provider = &settings.provider;
        if !provider.is_openai()
            && !provider.requires_openai_auth
            && !provider.uses_openai_actor_authorization()
        {
            return Vec::new();
        }
        let mut auth = thread_store
            .get::<ProviderAuthContext>()
            .map(|context| context.as_ref().clone())
            .unwrap_or_else(|| ProviderAuthContext {
                credentials: Arc::clone(&self.auth_manager),
                runtime_auth: None,
            });
        if let Some(lease) = auth_lease {
            auth.credentials = Arc::clone(lease.auth_manager());
        }

        let exposure = if settings.deferred {
            ToolExposure::Deferred
        } else {
            ToolExposure::Direct
        };
        vec![Arc::new(ImageGenerationTool::new(
            CodexImagesBackend::new(
                auth.model_provider(provider.clone()),
                settings.http_client_factory.clone(),
                thread_store
                    .get::<ThreadOriginator>()
                    .map(|originator| originator.0.clone()),
            ),
            config.save_root.clone(),
            thread_store.level_id().to_string(),
            settings.gif_enabled,
            exposure,
            settings.per_environment_context,
            step_store
                .get::<Arc<dyn ExtensionMetrics>>()
                .map(|metrics| Arc::clone(metrics.as_ref())),
        ))]
    }
}

#[cfg(test)]
#[path = "extension_tests.rs"]
mod tests;

/// Installs image generation using the host's settings and artifact storage policy.
pub fn install<C: Sync + 'static>(
    registry: &mut ExtensionRegistryBuilder<C>,
    auth_manager: Arc<AuthManager>,
    resolve_save_root: impl Fn(&C) -> Option<AbsolutePathBuf> + Send + Sync + 'static,
) where
    for<'a> ImageGenerationSettings: From<&'a C>,
{
    let extension = Arc::new(ImageGenerationExtension {
        auth_manager,
        config_from_host: Box::new(move |config: &C| ImageGenerationExtensionConfig {
            settings: ImageGenerationSettings::from(config),
            save_root: resolve_save_root(config),
        }),
    });
    registry.thread_lifecycle_contributor(extension.clone());
    registry.config_contributor(extension.clone());
    registry.tool_contributor(extension);
}
