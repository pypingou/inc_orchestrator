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

//! Holden-based Orchestration Actions
//!
//! This module provides orchestration actions that integrate with Holden
//! for advanced process management in containerized environments.

use super::{HoldenProcessManager, HoldenConfig};
use foundation::prelude::*;
use orchestration::prelude::*;
use std::sync::{Arc, Mutex};

/// Holden-based invoke action for spawning processes via agent
#[derive(Debug)]
pub struct HoldenInvokeAction {
    manager: Arc<Mutex<HoldenProcessManager>>,
    command: String,
    args: Vec<String>,
    auto_restart: bool,
}

impl HoldenInvokeAction {
    /// Create a new Holden invoke action
    pub fn new(
        manager: Arc<Mutex<HoldenProcessManager>>,
        command: String,
        args: Vec<String>,
    ) -> Self {
        Self {
            manager,
            command,
            args,
            auto_restart: true,
        }
    }

    /// Set whether to auto-restart processes
    pub fn with_auto_restart(mut self, auto_restart: bool) -> Self {
        self.auto_restart = auto_restart;
        self
    }

    /// Execute the action (spawn process via Holden)
    pub async fn execute(&self) -> Result<(), UserErrValue> {
        let manager = self.manager.lock().unwrap();

        // Convert String args to &str
        let args_refs: Vec<&str> = self.args.iter().map(|s| s.as_str()).collect();

        manager.spawn_process(&self.command, &args_refs)
            .map(|pid| {
                info!("Holden action spawned process: {} (PID: {})", self.command, pid);
            })
    }
}

/// Process monitoring action that checks for deaths and handles restarts
#[derive(Debug)]
pub struct HoldenMonitorAction {
    manager: Arc<Mutex<HoldenProcessManager>>,
    check_interval_ms: u64,
}

impl HoldenMonitorAction {
    /// Create a new Holden monitor action
    pub fn new(manager: Arc<Mutex<HoldenProcessManager>>) -> Self {
        Self {
            manager,
            check_interval_ms: 1000, // Default 1 second
        }
    }

    /// Set the monitoring check interval
    pub fn with_interval(mut self, interval_ms: u64) -> Self {
        self.check_interval_ms = interval_ms;
        self
    }

    /// Execute monitoring action
    pub async fn execute(&self) -> Result<(), UserErrValue> {
        let manager = self.manager.lock().unwrap();
        manager.monitor_processes().await
    }

    /// Run continuous monitoring (for long-running actions)
    pub async fn run_continuous(&self) -> Result<(), UserErrValue> {
        loop {
            self.execute().await?;

            // Sleep for check interval
            async_runtime::time::sleep(
                std::time::Duration::from_millis(self.check_interval_ms)
            ).await;
        }
    }
}

/// Process status reporting action
#[derive(Debug)]
pub struct HoldenStatusAction {
    manager: Arc<Mutex<HoldenProcessManager>>,
}

impl HoldenStatusAction {
    /// Create a new status action
    pub fn new(manager: Arc<Mutex<HoldenProcessManager>>) -> Self {
        Self { manager }
    }

    /// Execute status reporting
    pub fn execute(&self) -> Result<(), UserErrValue> {
        let manager = self.manager.lock().unwrap();

        let count = manager.process_count();
        let processes = manager.get_process_info();

        info!("Holden Process Status: {} active processes", count);

        for (pid, info) in processes {
            info!("  PID {}: {}", pid, info);
        }

        Ok(())
    }
}

/// Builder for creating Holden-based orchestration designs
#[derive(Debug)]
pub struct HoldenOrchestrationBuilder {
    config: HoldenConfig,
    processes: Vec<(String, Vec<String>)>,
}

impl HoldenOrchestrationBuilder {
    /// Create a new builder with default config
    pub fn new() -> Self {
        Self {
            config: HoldenConfig::default(),
            processes: Vec::new(),
        }
    }

    /// Set the Holden socket path
    pub fn with_socket_path(mut self, path: String) -> Self {
        self.config.socket_path = path;
        self
    }

    /// Enable or disable auto-restart
    pub fn with_auto_restart(mut self, auto_restart: bool) -> Self {
        self.config.auto_restart = auto_restart;
        self
    }

    /// Set communication timeout
    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.config.timeout_ms = timeout_ms;
        self
    }

    /// Add a process to be managed
    pub fn add_process(mut self, command: String, args: Vec<String>) -> Self {
        self.processes.push((command, args));
        self
    }

    /// Build the orchestration design
    pub fn build(self) -> Result<Design, CommonErrors> {
        let mut design = Design::new("HoldenOrchestration".into(), DesignConfig::default());

        // Create process manager
        let manager = Arc::new(Mutex::new(
            HoldenProcessManager::new(self.config)?
        ));

        // Register spawn actions for each process
        for (i, (command, args)) in self.processes.iter().enumerate() {
            let action_tag = format!("spawn_process_{}", i);

            let mgr_clone = Arc::clone(&manager);
            let cmd_clone = command.clone();
            let args_clone = args.clone();

            design.register_invoke_method_async(
                action_tag.into(),
                mgr_clone,
                move |_mgr| {
                    let cmd = cmd_clone.clone();
                    let args = args_clone.clone();
                    let mgr = _mgr.clone();

                    async move {
                        let manager = mgr.lock().unwrap();
                        let args_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
                        manager.spawn_process(&cmd, &args_refs)
                            .map(|_| ())
                    }
                }
            )?;
        }

        // Register monitoring action
        design.register_invoke_method_async(
            "monitor_processes".into(),
            Arc::clone(&manager),
            |mgr| async move {
                let manager = mgr.lock().unwrap();
                manager.monitor_processes().await
            }
        )?;

        // Register status action
        design.register_invoke_method(
            "process_status".into(),
            Arc::clone(&manager),
            |mgr| {
                let manager = mgr.lock().unwrap();
                let count = manager.process_count();
                info!("Active Holden processes: {}", count);
                Ok(())
            }
        )?;

        // Register events
        design.register_event("holden_start".into())?;
        design.register_event("holden_monitor".into())?;
        design.register_event("holden_status".into())?;

        // Create main orchestration program
        design.add_program("HoldenProcessOrchestration", move |design_instance, builder| {
            let mut sequence = SequenceBuilder::new()
                .with_step(SyncBuilder::from_design("holden_start", design_instance))
                .with_step(Invoke::from_design("process_status", design_instance));

            // Add spawn steps for each process
            for i in 0..self.processes.len() {
                let action_name = format!("spawn_process_{}", i);
                sequence = sequence.with_step(Invoke::from_design(&action_name, design_instance));
            }

            // Add monitoring loop
            sequence = sequence
                .with_step(SyncBuilder::from_design("holden_monitor", design_instance))
                .with_step(Invoke::from_design("monitor_processes", design_instance))
                .with_step(Invoke::from_design("process_status", design_instance));

            builder.with_run_action(sequence.build());

            Ok(())
        });

        Ok(design)
    }
}

impl Default for HoldenOrchestrationBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Helper functions for common Holden orchestration patterns
pub mod patterns {
    use super::*;

    /// Create a simple process spawning orchestration
    pub fn simple_process_spawn(
        socket_path: &str,
        command: &str,
        args: &[&str],
    ) -> Result<Design, CommonErrors> {
        HoldenOrchestrationBuilder::new()
            .with_socket_path(socket_path.to_string())
            .add_process(
                command.to_string(),
                args.iter().map(|s| s.to_string()).collect()
            )
            .build()
    }

    /// Create a multi-process orchestration with monitoring
    pub fn multi_process_orchestration(
        socket_path: &str,
        processes: &[(String, Vec<String>)],
    ) -> Result<Design, CommonErrors> {
        let mut builder = HoldenOrchestrationBuilder::new()
            .with_socket_path(socket_path.to_string())
            .with_auto_restart(true);

        for (command, args) in processes {
            builder = builder.add_process(command.clone(), args.clone());
        }

        builder.build()
    }

    /// Create a monitoring-only orchestration for existing processes
    pub fn monitoring_only(socket_path: &str) -> Result<Design, CommonErrors> {
        HoldenOrchestrationBuilder::new()
            .with_socket_path(socket_path.to_string())
            .build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::patterns;

    #[test]
    fn test_holden_orchestration_builder() {
        let builder = HoldenOrchestrationBuilder::new()
            .with_socket_path("/tmp/test.sock".to_string())
            .with_auto_restart(false)
            .with_timeout(3000)
            .add_process("echo".to_string(), vec!["hello".to_string()]);

        assert_eq!(builder.config.socket_path, "/tmp/test.sock");
        assert!(!builder.config.auto_restart);
        assert_eq!(builder.config.timeout_ms, 3000);
        assert_eq!(builder.processes.len(), 1);
    }

    #[test]
    fn test_simple_process_spawn_pattern() {
        let result = patterns::simple_process_spawn(
            "/tmp/test.sock",
            "echo",
            &["hello", "world"]
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_multi_process_pattern() {
        let processes = vec![
            ("echo".to_string(), vec!["hello".to_string()]),
            ("sleep".to_string(), vec!["5".to_string()]),
        ];

        let result = patterns::multi_process_orchestration(
            "/tmp/test.sock",
            &processes
        );

        assert!(result.is_ok());
    }
}