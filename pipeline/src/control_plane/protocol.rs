use anyhow::Context as _;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};

use super::ControlCommand;

/// A reconcile request carries ids and receipts, so the line may be long.
pub(super) const MAX_COMMAND_LEN: usize = 2048;
pub(super) const RECONCILE_PREFIX: &str = "reconcile ";
pub(super) const SUPPLY_PREFIX: &str = "supply ";
pub(super) const SUPPLY_HISTORY_PREFIX: &str = "supply-history ";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ClientRequest<'a> {
    Control(ControlCommand),
    Reconcile(&'a str),
    Supply(&'a str),
    SupplyHistory(&'a str),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ClientRequestError {
    Empty,
    Invalid,
}

impl ClientRequestError {
    pub(super) fn reply(self) -> &'static str {
        match self {
            Self::Empty => "err:empty\n",
            Self::Invalid => "err:invalid command\n",
        }
    }
}

/// Reads at most one byte beyond the limit so oversized frames can be rejected.
pub(super) async fn read_command_line(reader: impl AsyncRead + Unpin) -> anyhow::Result<String> {
    let mut line = String::new();
    BufReader::new(reader)
        .take((MAX_COMMAND_LEN + 1) as u64)
        .read_line(&mut line)
        .await
        .context("read control command")?;
    Ok(line)
}

/// Validates the frame before selecting a command, keeping JSON payloads unchanged.
pub(super) fn parse_client_request(line: &str) -> Result<ClientRequest<'_>, ClientRequestError> {
    if line.is_empty() {
        return Err(ClientRequestError::Empty);
    }
    if line.len() > MAX_COMMAND_LEN || !line.ends_with('\n') {
        return Err(ClientRequestError::Invalid);
    }
    let command = line.trim();
    if command.is_empty() {
        return Err(ClientRequestError::Empty);
    }
    if let Some(payload) = command.strip_prefix(SUPPLY_HISTORY_PREFIX) {
        return Ok(ClientRequest::SupplyHistory(payload));
    }
    if let Some(payload) = command.strip_prefix(SUPPLY_PREFIX) {
        return Ok(ClientRequest::Supply(payload));
    }
    if let Some(payload) = command.strip_prefix(RECONCILE_PREFIX) {
        return Ok(ClientRequest::Reconcile(payload));
    }
    if command.eq_ignore_ascii_case("pause") {
        return Ok(ClientRequest::Control(ControlCommand::Pause));
    }
    if command.eq_ignore_ascii_case("resume") {
        return Ok(ClientRequest::Control(ControlCommand::Resume));
    }
    Err(ClientRequestError::Invalid)
}

