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
