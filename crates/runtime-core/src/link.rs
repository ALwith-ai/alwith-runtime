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
}

pub(crate) enum AgentLink {
    Process(AgentProcess),
    /// What stops the agent, until it was asked to.
    Stream(Option<Stop>),
}

impl AgentLink {
    pub(crate) fn stream(stop: Stop) -> Self {
        Self::Stream(Some(stop))
    }

    /// The process this machine can look at, for the listing of agents.
    pub(crate) fn process_id(&self) -> Option<u32> {
        match self {
            Self::Process(process) => process.id(),
            Self::Stream(_) => None,
        }
    }

    /// The root of the processes whose listening ports are this agent's. An agent that is no process
    /// of this machine has none here.
    pub(crate) fn port_scan_root(&self) -> Option<u32> {
        match self {
            Self::Process(process) => Some(process.id().expect("running ACP agent has process id")),
            Self::Stream(_) => None,
        }
    }

    pub(crate) fn start_stop(&mut self) -> io::Result<()> {
        match self {
            Self::Process(process) => process.start_kill(),
            Self::Stream(stop) => stop.take().map_or(Ok(()), |stop| stop()),
        }
    }

    pub(crate) async fn stop_and_wait(&mut self) -> io::Result<()> {
        match self {
            Self::Process(process) => process.stop_and_wait().await.map(drop),
            // Called once the agent's output has ended: there is nothing left to wait for.
            Self::Stream(_) => self.start_stop(),
        }
    }
}

impl Drop for AgentLink {
    fn drop(&mut self) {
        // A process stops its own group when it is dropped.
        if let Self::Stream(stop) = self
            && let Some(stop) = stop.take()
            && let Err(error) = stop()
        {
            log::error!("stop ACP agent on drop: {error}");
        }
    }
}
