//! Edits a pool operation and keeps its request unchanged after submission.
use candid::Principal;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use liquidium_pipeline_core::tokens::asset_id::AssetId;

use crate::liquidation::supply_service::{SupplyAction, SupplyError, SupplyOperation, SupplyRequest, SupplyWallet};

const MAX_AMOUNT_INPUT_BYTES: usize = 100;
const PANEL_SCROLL_LINES: u16 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SupplyField {
    Pool,
    Account,
    Amount,
    Submit,
}

impl SupplyField {
    fn next(self) -> Self {
        match self {
            Self::Pool => Self::Account,
            Self::Account => Self::Amount,
            Self::Amount => Self::Submit,
            Self::Submit => Self::Pool,
        }
    }

    fn previous(self) -> Self {
        match self {
            Self::Pool => Self::Submit,
            Self::Account => Self::Pool,
            Self::Amount => Self::Account,
            Self::Submit => Self::Amount,
        }
    }
}

pub(super) enum SupplyInput {
    Handled,
    Close,
    Submit(SupplyRequest),
    Status(SupplyRequest),
}

pub(super) struct SupplyForm {
    pub(super) asset: AssetId,
    pub(super) action: SupplyAction,
    pub(super) field: SupplyField,
    pub(super) amount: String,
    pub(super) reply: Option<Result<SupplyOperation, SupplyError>>,
    pub(super) scroll: u16,
    pools: Vec<Principal>,
    pool_index: usize,
    edit_backup: Option<String>,
    request: Option<SupplyRequest>,
}

impl SupplyForm {
    /// Keeps the offered pools fixed so a background refresh cannot change the selected destination.
    pub(super) fn new(asset: AssetId, pools: Vec<Principal>, action: SupplyAction) -> Self {
        Self {
            asset,
            action,
            field: SupplyField::Pool,
            amount: "all".into(),
            reply: None,
            scroll: 0,
            pools,
            pool_index: 0,
            edit_backup: None,
            request: None,
        }
    }

    /// Restores the saved request and locks its original fields against accidental resubmission as a new operation.
    pub(super) fn resume(asset: AssetId, operation: SupplyOperation) -> Self {
        let request = operation.request.clone();
        let mut form = Self::new(asset, vec![request.pool], request.action.clone());
        form.amount = request.amount.clone();
        form.field = SupplyField::Submit;
        form.request = Some(request);
        form.reply = Some(Ok(operation));
        form
    }

    pub(super) fn selected_pool(&self) -> Option<Principal> {
        self.pools.get(self.pool_index).copied()
    }

    pub(super) fn editing(&self) -> bool {
        self.edit_backup.is_some()
    }

    pub(super) fn request_id(&self) -> Option<&str> {
        self.request.as_ref().map(|request| request.id.as_str())
    }

    /// Applies a reply only to the same submitted request, leaving its retry identity unchanged.
    pub(super) fn apply_reply(&mut self, id: &str, reply: Result<SupplyOperation, SupplyError>) -> bool {
        let Some(request) = self.request.as_ref().filter(|request| request.id == id) else {
            return false;
        };
        self.reply = Some(match reply {
            Ok(operation) if operation.request != *request => Err(SupplyError::Unavailable(
                "daemon reply does not match the submitted request; refresh its status".into(),
            )),
            reply => reply,
        });
        true
    }

    /// Returns the account shown on the form, fixing withdrawals to Main.
    pub(super) fn account(&self) -> SupplyWallet {
        match self.action {
            SupplyAction::Deposit { source } => source,
            SupplyAction::Withdraw => SupplyWallet::Main,
        }
    }

    /// Consumes form keys before global shortcuts can pause, quit, or navigate the TUI.
    pub(super) fn handle_key(&mut self, key: KeyEvent) -> SupplyInput {
        if self.editing() {
            self.edit_amount(key);
            return SupplyInput::Handled;
        }
        match key.code {
            KeyCode::Esc => return SupplyInput::Close,
            KeyCode::Char('r') if key.modifiers == KeyModifiers::NONE => {
                if let Some(request) = &self.request {
                    return SupplyInput::Status(request.clone());
                }
            }
            KeyCode::PageDown => self.scroll = self.scroll.saturating_add(PANEL_SCROLL_LINES),
            KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(PANEL_SCROLL_LINES),
            KeyCode::Down => self.field = self.field.next(),
            KeyCode::Up => self.field = self.field.previous(),
            KeyCode::Left | KeyCode::Right if self.request.is_none() => {
                self.change_choice(key.code == KeyCode::Right);
            }
            KeyCode::Enter if self.field == SupplyField::Amount && self.request.is_none() => {
                self.edit_backup = Some(self.amount.clone());
            }
            KeyCode::Enter if self.field == SupplyField::Submit => {
                if let Some(request) = self.submit_request() {
                    return SupplyInput::Submit(request);
                }
            }
            _ => {}
        }
        SupplyInput::Handled
    }

    /// Adds printable text only while the amount field is being edited.
    pub(super) fn paste(&mut self, text: &str) -> bool {
        if !self.editing() {
            return false;
        }
        self.type_amount(text.chars());
        true
    }

    fn edit_amount(&mut self, key: KeyEvent) {
        match (key.code, key.modifiers) {
            (KeyCode::Esc, _) => self.amount = self.edit_backup.take().unwrap(),
            (KeyCode::Enter, _) => self.edit_backup = None,
            (KeyCode::Backspace, _) => {
                self.amount.pop();
            }
            (KeyCode::Char(character), KeyModifiers::NONE | KeyModifiers::SHIFT) => {
                self.type_amount([character]);
            }
            _ => {}
        }
    }

    fn type_amount(&mut self, characters: impl IntoIterator<Item = char>) {
        for character in characters {
            if character.is_control() {
                continue;
            }
            if self.amount.len() + character.len_utf8() > MAX_AMOUNT_INPUT_BYTES {
                break;
            }
            self.amount.push(character);
        }
    }

    fn change_choice(&mut self, forward: bool) {
        match self.field {
            SupplyField::Pool if !self.pools.is_empty() => {
                self.pool_index = adjacent_index(self.pool_index, self.pools.len(), forward);
            }
            SupplyField::Account => {
                // Changes only a deposit source; withdrawal requests have no destination selector.
                if let SupplyAction::Deposit { source } = &mut self.action {
                    let wallets = [
                        SupplyWallet::Main,
                        SupplyWallet::Trader,
                        SupplyWallet::Recovery,
                        SupplyWallet::Bridge,
                    ];
                    let index = wallets.iter().position(|wallet| wallet == source).unwrap();
                    *source = wallets[adjacent_index(index, wallets.len(), forward)];
                }
            }
            _ => {}
        }
    }

    fn submit_request(&mut self) -> Option<SupplyRequest> {
        // Reuses the original intent even when the previous socket reply was lost.
        if let Some(request) = &self.request {
            return Some(request.clone());
        }
        let request = SupplyRequest {
            id: uuid::Uuid::new_v4().to_string(),
            pool: self.selected_pool()?,
            action: self.action.clone(),
            amount: self.amount.clone(),
        };
        self.request = Some(request.clone());
        Some(request)
    }
}

fn adjacent_index(index: usize, count: usize, forward: bool) -> usize {
    if forward {
        (index + 1) % count
    } else {
        (index + count - 1) % count
    }
}

#[cfg(test)]
#[path = "tests/supply_ui.rs"]
mod tests;
