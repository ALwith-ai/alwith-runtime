//! How the Runtime holds one agent. The ACP lines are the same every way; what differs is how the
//! agent is stopped and whether it is a process of this machine.

use std::io;

use tokio::io::{AsyncRead, AsyncWrite};

use crate::process::AgentProcess;

/// Where the Runtime writes one agent's ACP lines.
pub(crate) type AgentInput = Box<dyn AsyncWrite + Send + Unpin>;

type Stop = Box<dyn FnOnce() -> io::Result<()> + Send>;

/// An agent that is not a child process of this Runtime: one linked into the same process, or one
/// reached over a connection.
pub struct AgentStream {
    /// ACP lines to the agent, one JSON object a line.
    pub input: Box<dyn AsyncWrite + Send + Unpin>,
    /// ACP lines from the agent. Its end is the agent's exit, so a connection that can be restored
    /// keeps it open while it is being restored.
    pub output: Box<dyn AsyncRead + Send + Unpin>,
    /// Asks the agent to end; `output` ends once it has. Called at most once.
    pub stop: Stop,
    /// For an agent on another machine: whether the connection to it is there right now. Such an agent does not
    /// end with this Runtime. `None` for an agent that lives in this process.
    pub connected: Option<tokio::sync::watch::Receiver<bool>>,
}

pub(crate) enum AgentLink {
    Process(AgentProcess),
    /// What stops the agent, until it was asked to; and for one on another machine, whether the connection to it
    /// is there right now.
    Stream(Option<Stop>, Option<Connected>),
}

type Connected = tokio::sync::watch::Receiver<bool>;

impl AgentLink {
    pub(crate) fn stream(stop: Stop, connected: Option<Connected>) -> Self {
        Self::Stream(Some(stop), connected)
    }

    /// For an agent on another machine, whether the connection to it is there right now.
    pub(crate) fn connected(&self) -> Option<bool> {
        match self {
            Self::Process(_) => None,
            Self::Stream(_, connected) => connected.as_ref().map(|connected| *connected.borrow()),
        }
    }

    /// The process this machine can look at, for the listing of agents.
    pub(crate) fn process_id(&self) -> Option<u32> {
        match self {
            Self::Process(process) => process.id(),
            Self::Stream(..) => None,
        }
    }

    /// The root of the processes whose listening ports are this agent's. An agent that is no process
    /// of this machine has none here.
    pub(crate) fn port_scan_root(&self) -> Option<u32> {
        match self {
            Self::Process(process) => Some(process.id().expect("running ACP agent has process id")),
            Self::Stream(..) => None,
        }
    }

    pub(crate) fn start_stop(&mut self) -> io::Result<()> {
        match self {
            Self::Process(process) => process.start_kill(),
            Self::Stream(stop, _) => stop.take().map_or(Ok(()), |stop| stop()),
        }
    }

    pub(crate) async fn stop_and_wait(&mut self) -> io::Result<()> {
        match self {
            Self::Process(process) => process.stop_and_wait().await.map(drop),
            // Called once the agent's output has ended: there is nothing left to wait for.
            Self::Stream(..) => self.start_stop(),
        }
    }
}

impl Drop for AgentLink {
    fn drop(&mut self) {
        // A process stops its own group when it is dropped.
        if let Self::Stream(stop, _) = self
            && let Some(stop) = stop.take()
            && let Err(error) = stop()
        {
            log::error!("stop ACP agent on drop: {error}");
        }
    }
}
