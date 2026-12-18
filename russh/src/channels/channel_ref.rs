use std::sync::Arc;

use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;

use super::{ChannelFlow, WindowSizeRef};
use crate::{ChannelMsg, Error};

/// A handle to the [`super::Channel`]'s to be able to transmit messages
/// to it and update it's `window_size`.
#[derive(Debug)]
pub struct ChannelRef {
    pub(super) sender: Sender<ChannelMsg>,
    pub(super) window_size: WindowSizeRef,
    pub(super) flow: Option<Arc<ChannelFlow>>,
}

impl ChannelRef {
    pub fn new(sender: Sender<ChannelMsg>) -> Self {
        Self {
            sender,
            window_size: WindowSizeRef::new(0),
            flow: None,
        }
    }

    pub(crate) fn with_flow(sender: Sender<ChannelMsg>, flow: Arc<ChannelFlow>) -> Self {
        Self {
            flow: Some(flow),
            ..Self::new(sender)
        }
    }

    pub(crate) fn window_size(&self) -> &WindowSizeRef {
        &self.window_size
    }

    pub(crate) fn flow(&self) -> Option<&Arc<ChannelFlow>> {
        self.flow.as_ref()
    }

    /// Flow-controlled and the reader still exists: credit the window on consumption.
    pub(crate) fn credits_on_consumption(&self) -> bool {
        self.flow.is_some() && !self.sender.is_closed()
    }

    /// Never park the session loop behind a flow-controlled reader. Data consumes
    /// the byte window. Losing a required reply would desynchronize the channel,
    /// so exceeding the control limit fails the session.
    pub(crate) async fn deliver(&self, msg: ChannelMsg) -> Result<(), Error> {
        if self.flow.is_none() {
            let _ = self.sender.send(msg).await;
            return Ok(());
        }
        self.try_deliver(msg)
    }

    fn try_deliver(&self, msg: ChannelMsg) -> Result<(), Error> {
        // Reserve the queue slot first so closed readers require no accounting
        // and the control count is published before the reader can release it.
        let permit = match self.sender.try_reserve() {
            Ok(permit) => permit,
            Err(TrySendError::Closed(())) => return Ok(()),
            Err(TrySendError::Full(())) => return Err(Error::Inconsistent),
        };
        if let Some(flow) = &self.flow
            && msg.window_bytes().is_none()
            && !flow.reserve_control(matches!(msg, ChannelMsg::WindowAdjusted { .. }))
        {
            return Err(Error::Inconsistent);
        }
        permit.send(msg);
        Ok(())
    }

    /// Window changes have already been applied to the writer. Their notifications are optional.
    pub(crate) fn deliver_info(&self, msg: ChannelMsg) {
        let _ = self.try_deliver(msg);
    }
}

impl std::ops::Deref for ChannelRef {
    type Target = Sender<ChannelMsg>;

    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}
