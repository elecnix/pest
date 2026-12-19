//! Named models, so that `rattle-agent new --model NAME` needs no API, base URL or key on its command line.
//!
//! The file is `$PEST_CONFIG`, or else `~/.config/pest/models.json`:
//!
//! ```json
//! {
//!   "providers": {
//!     "ollama-cloud": {"api": "messages", "base_url": "https://ollama.com/v1", "key_file": "~/.config/pest/ollama.key"}
//!   },
//!   "models": {"glm-5.3-flash": "ollama-cloud"},
//!   "default": "glm-5.3-flash"
//! }
//! ```
//!
//! A provider names its key with `key_file`, a file whose first line is the key, or with `key_env`, a variable
//! of the server's environment. The server reads the key for each request, so a new key needs no restart.

use std::path::{Path, PathBuf};

use crate::json::{self, Value};
use crate::provider::Api;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub model: String,
    pub api: Api,
    pub base_url: String,
    pub key_env: String,
    pub key_file: String,
}

pub fn config_path() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("PEST_CONFIG") {
        return Some(PathBuf::from(p));
    }
    std::env::var_os("HOME").map(|h| Path::new(&h).join(".config/pest/models.json"))
}

/// Expands a leading `~/` to the home folder.
pub fn expand(path: &str) -> String {
    match (path.strip_prefix("~/"), std::env::var("HOME")) {
        (Some(rest), Ok(home)) => format!("{home}/{rest}"),
        _ => path.to_string(),
    }
}

/// The model `name`, or the configuration's default when `name` is `None`.
pub fn resolve(config: &Value, name: Option<&str>) -> Result<Resolved, String> {
    let model = match name {
        Some(n) => n.to_string(),
        None => config.text_at("default").ok_or("the model configuration has no default model; pass --model")?.to_string(),
    };
    let provider_name = match config.get("models").and_then(|m| m.get(&model)) {
        Some(v) => v.text().ok_or_else(|| format!("model {model}: its value must be a provider's name"))?.to_string(),
        None => return Err(format!("the model configuration does not name the model {model}")),
    };
    let provider = config.get("providers").and_then(|p| p.get(&provider_name)).ok_or_else(|| format!("model {model}: there is no provider named {provider_name}"))?;
    let api_name = provider.text_at("api").ok_or_else(|| format!("provider {provider_name} has no api"))?;
    let api = Api::parse(api_name).ok_or_else(|| format!("provider {provider_name}: api is responses or messages"))?;
    let base_url = provider.text_at("base_url").ok_or_else(|| format!("provider {provider_name} has no base_url"))?.to_string();
    crate::http::parse_url(&base_url).map_err(|e| format!("provider {provider_name}: {e}"))?;
    let key_file = provider.text_at("key_file").map(expand).unwrap_or_default();
    let key_env = provider.text_at("key_env").unwrap_or("").to_string();
    Ok(Resolved { model, api, base_url, key_env, key_file })
}

/// Reads the configuration file.
pub fn load() -> Result<Value, String> {
    let path = config_path().ok_or("HOME is not set, and PEST_CONFIG names no file")?;
    let bytes = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    json::parse(&bytes).map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"{
        "providers": {
            "cloud": {"api": "messages", "base_url": "https://ollama.com/v1", "key_file": "~/keys/cloud"},
            "local": {"api": "responses", "base_url": "http://127.0.0.1:11434/v1", "key_env": "LOCAL_KEY"},
            "broken": {"api": "chat", "base_url": "http://x/v1"}
        },
        "models": {"big": "cloud", "small": "local", "odd": "broken", "lost": "nowhere"},
        "default": "small"
    }"#;

    #[test]
    fn resolves_models() {
        let config = json::parse(CONFIG.as_bytes()).unwrap();
        let home = std::env::var("HOME").unwrap();
        let big = resolve(&config, Some("big")).unwrap();
        assert_eq!((big.api, big.base_url.as_str(), big.key_file), (Api::Messages, "https://ollama.com/v1", format!("{home}/keys/cloud")));
        let small = resolve(&config, None).unwrap();
        assert_eq!((small.model.as_str(), small.api, small.key_env.as_str(), small.key_file.as_str()), ("small", Api::Responses, "LOCAL_KEY", ""));
        assert!(resolve(&config, Some("odd")).unwrap_err().contains("responses or messages"));
        assert!(resolve(&config, Some("lost")).unwrap_err().contains("no provider named nowhere"));
        assert!(resolve(&config, Some("other")).unwrap_err().contains("does not name"));
    }
}
