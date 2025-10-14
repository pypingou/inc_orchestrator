//
// Copyright (c) 2025 Contributors to the Eclipse Foundation
//
// See the NOTICE file(s) distributed with this work for additional
// information regarding copyright ownership.
//
// This program and the accompanying materials are made available under the
// terms of the Apache License Version 2.0 which is available at
// <https://www.apache.org/licenses/LICENSE-2.0>
//
// SPDX-License-Identifier: Apache-2.0
//

//! # Holden Agent Integration
//!
//! This module provides integration between inc_orchestrator and the Holden
//! process orchestration agent. It enables spawning processes via Holden's
//! stateless agent and managing them using pidfd-based monitoring.

use async_runtime::prelude::*;
use foundation::prelude::*;
use orchestration::prelude::*;
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex};

pub mod holden_client;
pub mod pidfd_monitor;
pub mod holden_actions;

pub use holden_client::HoldenClient;
pub use pidfd_monitor::PidfdMonitor;
pub use holden_actions::HoldenInvokeAction;

/// Configuration for Holden agent integration
#[derive(Debug, Clone)]
pub struct HoldenConfig {
    /// Path to Holden agent Unix socket
    pub socket_path: String,
    /// Whether to enable automatic process restart
    pub auto_restart: bool,
    /// Timeout for agent communication (in milliseconds)
    pub timeout_ms: u64,
}

impl Default for HoldenConfig {
    fn default() -> Self {
        Self {
            socket_path: "/tmp/process_orchestrator.sock".to_string(),
            auto_restart: true,
            timeout_ms: 5000,
        }
    }
}

/// Represents a process managed via Holden agent
#[derive(Debug)]
pub struct HoldenProcess {
    /// Process ID as returned by agent
    pub pid: u32,
    /// pidfd file descriptor for monitoring
    pub pidfd: RawFd,
    /// Command that was executed
    pub command: String,
    /// Arguments passed to command
    pub args: Vec<String>,
}

impl HoldenProcess {
    pub fn new(pid: u32, pidfd: RawFd, command: String, args: Vec<String>) -> Self {
        Self {
            pid,
            pidfd,
            command,
            args,
        }
    }
}

/// Manager for Holden-spawned processes
#[derive(Debug)]
pub struct HoldenProcessManager {
    config: HoldenConfig,
    client: Arc<Mutex<HoldenClient>>,
    monitor: Arc<Mutex<PidfdMonitor>>,
    processes: Arc<Mutex<Vec<HoldenProcess>>>,
}

impl HoldenProcessManager {
    /// Create a new Holden process manager
    pub fn new(config: HoldenConfig) -> Result<Self, CommonErrors> {
        let client = Arc::new(Mutex::new(HoldenClient::new(&config.socket_path)?));
        let monitor = Arc::new(Mutex::new(PidfdMonitor::new()));
        let processes = Arc::new(Mutex::new(Vec::new()));

        Ok(Self {
            config,
            client,
            monitor,
            processes,
        })
    }

    /// Spawn a process via Holden agent
    pub fn spawn_process(&self, command: &str, args: &[&str]) -> Result<u32, UserErrValue> {
        let mut client = self.client.lock().unwrap();

        match client.start_process(command, args) {
            Ok((pid, pidfd)) => {
                let process = HoldenProcess::new(
                    pid,
                    pidfd,
                    command.to_string(),
                    args.iter().map(|s| s.to_string()).collect(),
                );

                // Add to monitor
                if self.config.auto_restart {
                    let mut monitor = self.monitor.lock().unwrap();
                    monitor.add_process(pidfd)?;
                }

                // Store process info
                let mut processes = self.processes.lock().unwrap();
                processes.push(process);

                info!("Spawned process via Holden agent: {} (PID: {})", command, pid);
                Ok(pid)
            }
            Err(e) => {
                error!("Failed to spawn process via Holden: {}", e);
                Err(UserErrValue::from(1))
            }
        }
    }

    /// Check if any processes have died and handle restart
    pub async fn monitor_processes(&self) -> Result<(), UserErrValue> {
        let mut monitor = self.monitor.lock().unwrap();

        while let Some(dead_pidfd) = monitor.check_for_deaths()? {
            if self.config.auto_restart {
                self.restart_process(dead_pidfd).await?;
            }
        }

        Ok(())
    }

    /// Restart a process that has died
    async fn restart_process(&self, dead_pidfd: RawFd) -> Result<(), UserErrValue> {
        let mut processes = self.processes.lock().unwrap();

        // Find the process that died
        if let Some(pos) = processes.iter().position(|p| p.pidfd == dead_pidfd) {
            let dead_process = processes.remove(pos);
            drop(processes); // Release lock before spawning

            info!("Process {} (PID: {}) died, restarting...", dead_process.command, dead_process.pid);

            // Restart the process
            let args: Vec<&str> = dead_process.args.iter().map(|s| s.as_str()).collect();
            self.spawn_process(&dead_process.command, &args)?;
        }

        Ok(())
    }

    /// Get count of active processes
    pub fn process_count(&self) -> usize {
        self.processes.lock().unwrap().len()
    }

    /// Get information about all managed processes
    pub fn get_process_info(&self) -> Vec<(u32, String)> {
        self.processes
            .lock()
            .unwrap()
            .iter()
            .map(|p| (p.pid, format!("{} {:?}", p.command, p.args)))
            .collect()
    }
}

/// Integration point for adding Holden support to designs
pub trait HoldenDesignExt {
    /// Register a Holden-based invoke action
    fn register_holden_invoke(
        &self,
        tag: Tag,
        manager: Arc<Mutex<HoldenProcessManager>>,
        command: String,
        args: Vec<String>,
    ) -> Result<OrchestrationTag, CommonErrors>;

    /// Register a Holden process monitoring action
    fn register_holden_monitor(
        &self,
        tag: Tag,
        manager: Arc<Mutex<HoldenProcessManager>>,
    ) -> Result<OrchestrationTag, CommonErrors>;
}

impl HoldenDesignExt for Design {
    fn register_holden_invoke(
        &self,
        tag: Tag,
        manager: Arc<Mutex<HoldenProcessManager>>,
        command: String,
        args: Vec<String>,
    ) -> Result<OrchestrationTag, CommonErrors> {
        self.register_invoke_method_async(
            tag,
            manager,
            move |mgr| {
                let cmd = command.clone();
                let args = args.clone();
                async move {
                    let manager = mgr.lock().unwrap();
                    let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                    manager.spawn_process(&cmd, &args_refs)
                        .map(|_| ())
                        .map_err(|e| e)
                }
            }
        )
    }

    fn register_holden_monitor(
        &self,
        tag: Tag,
        manager: Arc<Mutex<HoldenProcessManager>>,
    ) -> Result<OrchestrationTag, CommonErrors> {
        self.register_invoke_method_async(
            tag,
            manager,
            |mgr| async move {
                let manager = mgr.lock().unwrap();
                manager.monitor_processes().await
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_holden_config_default() {
        let config = HoldenConfig::default();
        assert_eq!(config.socket_path, "/tmp/process_orchestrator.sock");
        assert!(config.auto_restart);
        assert_eq!(config.timeout_ms, 5000);
    }

    #[test]
    fn test_holden_process_creation() {
        let process = HoldenProcess::new(
            1234,
            5,
            "echo".to_string(),
            vec!["hello".to_string()],
        );

        assert_eq!(process.pid, 1234);
        assert_eq!(process.pidfd, 5);
        assert_eq!(process.command, "echo");
        assert_eq!(process.args, vec!["hello"]);
    }
}