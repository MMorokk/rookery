use super::*;

impl NativeAdapter {
    pub(crate) fn command(&self, r: &LaunchRequest) -> Result<CommandSpec> {
        let a = &r.assignment;
        let model = self.model(a)?;
        let config = a
            .workspace
            .config_dir
            .to_str()
            .ok_or_else(|| error(F::UnsupportedCapability))?;
        let mut env = a.env.clone();
        env.insert("HOME".into(), config.into());
        env.insert("USERPROFILE".into(), config.into());
        let read = a.permission_mode == PermissionMode::ReadOnly;
        let mut spec = a.mcp.clone();
        if let Some(m) = &mut spec {
            if !m.command.is_absolute()
                || m.credential_file
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                return Err(error(F::AmbiguousDenial));
            }
            if a.workspace.kind != RuntimeKind::Native {
                let suffix = m
                    .credential_file
                    .strip_prefix(&a.workspace.config_dir)
                    .or_else(|_| m.credential_file.strip_prefix("/worker"))
                    .map_err(|_| error(F::AmbiguousDenial))?;
                m.credential_file = Path::new("/worker").join(suffix);
            }
        }
        let mcp=spec.as_ref().map(|m|json!({"command":m.command,"args":m.args,"env":{"ROOKERY_CREDENTIAL_FILE":m.credential_file}}));
        let flags = match self.harness {
            H::ClaudeCode => {
                env.insert("CLAUDE_CONFIG_DIR".into(), config.into());
                vec![
                    "-p",
                    "--verbose",
                    "--input-format",
                    "stream-json",
                    "--output-format",
                    "stream-json",
                    "--model",
                    &model,
                    "--permission-mode",
                    if read { "plan" } else { "default" },
                    "--strict-mcp-config",
                    "--setting-sources",
                    "user",
                ]
            }
            H::Codex => {
                env.insert("CODEX_HOME".into(), config.into());
                vec!["app-server"]
            }
            H::Antigravity => vec![
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--model",
                &model,
                "--mode",
                if read { "plan" } else { "accept-edits" },
                "--sandbox",
            ],
            H::QwenCode => {
                // The loopback server requires no authentication. Supply the documented
                // non-secret placeholder to prevent interactive account selection.
                env.insert("OPENAI_API_KEY".into(), "local-only".into());
                vec![
                    "--output-format",
                    "stream-json",
                    "--auth-type",
                    "openai",
                    "--model",
                    &model,
                    "--approval-mode",
                    if read { "plan" } else { "default" },
                    "--advisor",
                    "off",
                ]
            }
            H::Opencode => {
                let mut config = json!({"enabled_providers":["ollama"],"provider":{"ollama":{"npm":"@ai-sdk/openai-compatible","name":"Ollama","options":{"baseURL":format!("{}/v1",endpoint(a)?)},"models":{(model.clone()):{"name":model}}}},"permission":{"bash":"deny","edit":if read{"deny"}else{"ask"},"external_directory":"deny","webfetch":"deny"}});
                if let Some(m) = &spec {
                    let mut command = vec![m
                        .command
                        .to_str()
                        .ok_or_else(|| error(F::UnsupportedCapability))?
                        .to_owned()];
                    command.extend(m.args.clone());
                    config["mcp"] = json!({"rookery":{"type":"local","command":command,"environment":{"ROOKERY_CREDENTIAL_FILE":m.credential_file}}});
                }
                env.insert("OPENCODE_CONFIG_CONTENT".into(), config.to_string());
                env.insert("OPENCODE_DISABLE_PROJECT_CONFIG".into(), "1".into());
                vec!["run", "--standalone", "--format", "json"]
            }
        };
        let mut args: Vec<String> = flags.into_iter().map(str::to_owned).collect();
        match self.harness {
            H::QwenCode => {
                args.extend(["--openai-base-url".into(), format!("{}/v1", endpoint(a)?)])
            }
            H::Opencode => args.extend(["--model".into(), format!("ollama/{model}")]),
            _ => {}
        }
        if let Some(server) = mcp {
            match self.harness {
                H::ClaudeCode | H::QwenCode => args.extend([
                    "--mcp-config".into(),
                    json!({"mcpServers":{"rookery":server}}).to_string(),
                ]),
                H::Antigravity => args.extend([
                    "--settings".into(),
                    json!({"mcpServers":{"rookery":server}}).to_string(),
                ]),
                H::Codex => {
                    for k in ["command", "args"] {
                        args.extend([
                            "-c".into(),
                            format!("mcp_servers.rookery.{k}={}", server[k]),
                        ]);
                    }
                    args.extend([
                        "-c".into(),
                        format!(
                            "mcp_servers.rookery.env.ROOKERY_CREDENTIAL_FILE={}",
                            server["env"]["ROOKERY_CREDENTIAL_FILE"]
                        ),
                    ]);
                }
                _ => {}
            }
        }
        if let Some(proxy) = &a.account_proxy {
            proxy_env(self.harness, a.workspace.kind, proxy, &mut args, &mut env)?;
        }
        if let Some(id) = &r.resume {
            if !valid_id(&id.0) {
                return Err(error(F::ProtocolMismatch));
            }
            if matches!(a.harness, H::ClaudeCode | H::Antigravity) {
                resume(&mut args, a.harness, id)
            }
        }
        Ok(CommandSpec {
            program: a.executable.clone(),
            args,
            env,
            cwd: a.workspace.root.clone(),
        })
    }
}

/// Point the harness at the daemon's loopback account proxy (spec 7.7 tier
/// 1; `docs/contracts/account-proxy.md`). The base URL is not secret; the
/// per-worker proxy token goes only into the command environment, whose
/// values `CommandSpec`'s `Debug` never prints, never into argv. Only native
/// runtimes can reach a loopback listener, and only harnesses with a
/// documented base-URL override are mapped (live gate unverified).
/// `http://<loopback ip>:<port>` with no user info, path, query or fragment.
fn loopback_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else {
        return false;
    };
    let loopback = match u.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    u.scheme() == "http"
        && loopback
        && u.port().is_some()
        && u.username().is_empty()
        && u.password().is_none()
        && matches!(u.path(), "" | "/")
        && u.query().is_none()
        && u.fragment().is_none()
}

fn proxy_env(
    harness: H,
    runtime: RuntimeKind,
    proxy: &AccountProxyEndpoint,
    args: &mut Vec<String>,
    env: &mut BTreeMap<String, String>,
) -> Result<()> {
    if runtime != RuntimeKind::Native || !loopback_url(&proxy.base_url) {
        return Err(error(F::UnsupportedCapability));
    }
    match harness {
        H::ClaudeCode => {
            // Documented: ANTHROPIC_AUTH_TOKEN ranks above ANTHROPIC_API_KEY
            // and the saved login; drop any key so the proxy token is used.
            env.remove("ANTHROPIC_API_KEY");
            env.insert("ANTHROPIC_BASE_URL".into(), proxy.base_url.clone());
            env.insert("ANTHROPIC_AUTH_TOKEN".into(), proxy.token.clone());
        }
        H::Codex => {
            args.extend([
                "-c".into(),
                format!("openai_base_url={}", json!(proxy.base_url)),
            ]);
            env.insert("OPENAI_API_KEY".into(), proxy.token.clone());
        }
        _ => return Err(error(F::UnsupportedCapability)),
    }
    Ok(())
}

pub(crate) fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with('-')
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.:-".contains(&c))
        && redact(s) == s
}
pub(crate) fn resume(args: &mut Vec<String>, h: H, id: &SessionId) {
    args.extend([
        match h {
            H::Opencode => "--session",
            H::Antigravity => "--conversation",
            _ => "--resume",
        }
        .into(),
        id.0.clone(),
    ]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint() -> AccountProxyEndpoint {
        AccountProxyEndpoint {
            base_url: "http://127.0.0.1:40123".into(),
            token: "rkp_canary_token_value".into(),
        }
    }

    #[test]
    fn claude_proxy_token_goes_to_env_never_argv() {
        let (mut args, mut env) = (Vec::new(), BTreeMap::new());
        env.insert("ANTHROPIC_API_KEY".into(), "stale".into());
        proxy_env(
            H::ClaudeCode,
            RuntimeKind::Native,
            &endpoint(),
            &mut args,
            &mut env,
        )
        .unwrap();
        assert!(args.is_empty());
        assert_eq!(env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:40123");
        assert_eq!(env["ANTHROPIC_AUTH_TOKEN"], "rkp_canary_token_value");
        assert!(!env.contains_key("ANTHROPIC_API_KEY"));
        assert!(!format!("{:?}", endpoint()).contains("canary"));
    }

    #[test]
    fn codex_proxy_url_in_config_token_in_env() {
        let (mut args, mut env) = (Vec::new(), BTreeMap::new());
        proxy_env(
            H::Codex,
            RuntimeKind::Native,
            &endpoint(),
            &mut args,
            &mut env,
        )
        .unwrap();
        assert_eq!(args, ["-c", "openai_base_url=\"http://127.0.0.1:40123\""]);
        assert!(args.iter().all(|a| !a.contains("canary")));
        assert_eq!(env["OPENAI_API_KEY"], "rkp_canary_token_value");
    }

    #[test]
    fn proxy_refused_off_loopback_in_containers_and_for_unmapped_harnesses() {
        let mut far = endpoint();
        far.base_url = "http://10.0.0.2:40123".into();
        let mut userinfo = endpoint();
        userinfo.base_url = "http://127.0.0.1:80@evil.example:40123".into();
        let mut creds = endpoint();
        creds.base_url = "http://user:pw@127.0.0.1:40123".into();
        let mut lookalike = endpoint();
        lookalike.base_url = "http://127.0.0.1.evil.example:40123".into();
        for (h, rt, p) in [
            (H::ClaudeCode, RuntimeKind::Oci, endpoint()),
            (H::ClaudeCode, RuntimeKind::Native, far),
            (H::ClaudeCode, RuntimeKind::Native, userinfo),
            (H::ClaudeCode, RuntimeKind::Native, creds),
            (H::ClaudeCode, RuntimeKind::Native, lookalike),
            (H::Antigravity, RuntimeKind::Native, endpoint()),
            (H::QwenCode, RuntimeKind::Native, endpoint()),
        ] {
            let (mut args, mut env) = (Vec::new(), BTreeMap::new());
            assert!(proxy_env(h, rt, &p, &mut args, &mut env).is_err());
            assert!(env.is_empty() && args.is_empty());
        }
    }
}
