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

//! # Holden Integration Example
//!
//! This example demonstrates how to use inc_orchestrator with Holden's
//! process orchestration agent for advanced container-based process management.
//!
//! ## Prerequisites
//!
//! 1. Holden agent must be running:
//!    ```bash
//!    # In the holden directory
//!    make all
//!    ./bin/agent
//!    ```
//!
//! 2. Run this example:
//!    ```bash
//!    cargo run --example holden_integration -- echo "Hello from Holden!" sleep 3
//!    ```
//!
//! ## Features Demonstrated
//!
//! - Process spawning via Holden agent in containers
//! - pidfd-based process monitoring
//! - Automatic process restart on death
//! - Integration with inc_orchestrator's event system
//! - Advanced orchestration patterns

use async_runtime::{
    runtime::async_runtime::AsyncRuntimeBuilder,
    scheduler::execution_engine::ExecutionEngineBuilder,
};
use core::time::Duration;
use foundation::prelude::*;
use logging_tracing::{TraceScope, TracingLibraryBuilder};
use orchestration::{
    api::{design::Design, Orchestration},
    common::DesignConfig,
    prelude::*,
};
use std::{env, sync::{Arc, Mutex}, os::unix::io::RawFd};

mod holden_client;
mod pidfd_monitor;

use holden_client::HoldenClient;
use pidfd_monitor::PidfdMonitor;

// Temporarily copy types here to avoid module complexity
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

/// Manager for Holden-spawned processes
#[derive(Debug)]
pub struct HoldenProcessManager {
    config: HoldenConfig,
    client: Arc<Mutex<HoldenClient>>,
    monitor: Arc<Mutex<PidfdMonitor>>,
    processes: Arc<Mutex<Vec<(u32, String, Vec<String>, Option<RawFd>)>>>, // (pid, command, args, pidfd)
    execution_behavior: ExecutionBehavior,
}

impl HoldenProcessManager {
    /// Create a new Holden process manager
    pub fn new(config: HoldenConfig, execution_behavior: ExecutionBehavior) -> Result<Self, CommonErrors> {
        let client = Arc::new(Mutex::new(HoldenClient::new(&config.socket_path)?));
        let monitor = Arc::new(Mutex::new(PidfdMonitor::new()));
        let processes = Arc::new(Mutex::new(Vec::new(10))); // Initial capacity

        Ok(Self {
            config,
            client,
            monitor,
            processes,
            execution_behavior,
        })
    }

    /// Spawn a process via Holden agent
    pub fn spawn_process(&self, command: &str, args: &[&str]) -> Result<u32, UserErrValue> {
        let mut client = self.client.lock().unwrap();

        match client.start_process(command, args) {
            Ok((pid, pidfd)) => {
                // Add to monitor
                if self.config.auto_restart {
                    let mut monitor = self.monitor.lock().unwrap();
                    monitor.add_process(pidfd)?;
                }

                // Store process info with pidfd
                let mut processes = self.processes.lock().unwrap();
                let mut args_vec = Vec::new(args.len());
                for arg in args {
                    args_vec.push(arg.to_string());
                }
                let pidfd_to_store = if self.config.auto_restart { Some(pidfd) } else { None };
                processes.push((pid, command.to_string(), args_vec, pidfd_to_store));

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
    pub fn monitor_processes(&self) -> Result<(), UserErrValue> {
        match &self.execution_behavior {
            ExecutionBehavior::OneShot => {
                // For one-shot: do nothing, processes run and exit
            }
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: use pidfd monitoring for death detection
                // Collect all dead processes first, then restart them without holding monitor lock
                let mut dead_processes: std::vec::Vec<(String, std::vec::Vec<String>)> = std::vec::Vec::new();

                // Check for deaths and collect process info (holding monitor lock briefly)
                {
                    let mut monitor = self.monitor.lock().unwrap();

                    while let Some(dead_pidfd) = monitor.check_for_deaths()? {
                        // Find the dead process in our tracking
                        let mut processes = self.processes.lock().unwrap();
                        let mut index_to_remove: Option<usize> = None;

                        // Find the process with the matching pidfd
                        for i in 0..processes.len() {
                            let (pid, command, _args, pidfd_opt) = &processes[i];
                            if let Some(pidfd) = pidfd_opt {
                                if *pidfd == dead_pidfd {
                                    info!("Process '{}' (PID: {}) has died, marking for restart", command, pid);

                                    // Copy the process info for restart (since foundation Vec doesn't implement Clone)
                                    let mut args_copy = std::vec::Vec::new();
                                    let (_, _, args, _) = &processes[i];
                                    for j in 0..args.len() {
                                        args_copy.push(args[j].clone());
                                    }

                                    dead_processes.push((command.clone(), args_copy));
                                    index_to_remove = Some(i);
                                    break;
                                }
                            }
                        }

                        // Remove the dead process from tracking
                        if let Some(idx) = index_to_remove {
                            let (pid, command, _, _) = processes.remove(idx);
                            info!("Removed dead process '{}' (PID: {}) from tracking", command, pid);
                        } else {
                            warn!("Dead pidfd {} not found in process tracking, cannot restart", dead_pidfd);
                        }
                    }
                } // monitor lock dropped here

                // Now restart all dead processes without holding any locks
                for (command, args) in dead_processes {
                    let mut args_refs = std::vec::Vec::new();
                    for i in 0..args.len() {
                        args_refs.push(args[i].as_str());
                    }

                    match self.spawn_process(&command, &args_refs) {
                        Ok(new_pid) => {
                            info!("Restarted '{}' with new PID: {}", command, new_pid);
                        }
                        Err(e) => {
                            error!("Failed to restart '{}': {:?}", command, e);
                        }
                    }
                }
            }
            ExecutionBehavior::Periodic { .. } => {
                // For periodic: check for finished processes and clean up accumulation
                let mut finished_pids = std::vec::Vec::new();

                // First pass: collect dead process PIDs
                {
                    let processes = self.processes.lock().unwrap();
                    for (pid, command, _args, _pidfd) in processes.iter() {
                        if !self.is_process_alive(*pid) {
                            info!("Process '{}' (PID: {}) has finished, marking for cleanup", command, pid);
                            finished_pids.push(*pid);
                        }
                    }
                }

                // Second pass: remove finished processes from tracking
                if !finished_pids.is_empty() {
                    let mut processes = self.processes.lock().unwrap();
                    let mut indices_to_remove = std::vec::Vec::new();

                    for i in 0..processes.len() {
                        let (pid, _command, _args, _pidfd) = &processes[i];
                        if finished_pids.contains(pid) {
                            indices_to_remove.push(i);
                        }
                    }

                    // Remove in reverse order to maintain indices
                    for &i in indices_to_remove.iter().rev() {
                        let (pid, command, _, _) = processes.remove(i);
                        info!("Cleaned up process '{}' (PID: {}) from tracking", command, pid);
                    }

                    if !indices_to_remove.is_empty() {
                        info!("Cleaned up {} finished processes from Holden tracking", indices_to_remove.len());
                    }
                }
            }
        }

        Ok(())
    }

    /// Get count of active processes
    pub fn process_count(&self) -> usize {
        self.processes.lock().unwrap().len()
    }

    /// Get information about all managed processes
    pub fn get_process_info(&self) -> Vec<(u32, String)> {
        let processes = self.processes.lock().unwrap();
        let mut result = Vec::new(processes.len());
        for (pid, command, args, _pidfd) in processes.iter() {
            if args.is_empty() {
                result.push((*pid, command.clone()));
            } else {
                let args_str = format!("[{}]", args.iter().map(|s| format!("\"{}\"", s)).collect::<std::vec::Vec<_>>().join(", "));
                result.push((*pid, format!("{} {}", command, args_str)));
            }
        }
        result
    }

    /// Test connectivity to Holden agent
    pub fn test_connectivity(&self) -> Result<(), UserErrValue> {
        info!("Testing Holden agent connectivity...");

        // Try to create a client and ping the agent
        match HoldenClient::new(&self.config.socket_path) {
            Ok(mut client) => {
                match client.ping() {
                    Ok(()) => {
                        info!("✓ Holden agent is reachable and responsive");
                        Ok(())
                    }
                    Err(e) => {
                        error!("✗ Holden agent ping failed: {}", e);
                        Err(UserErrValue::from(2))
                    }
                }
            }
            Err(_) => {
                error!("✗ Failed to create Holden client");
                Err(UserErrValue::from(1))
            }
        }
    }

    /// Check if a process is still alive
    fn is_process_alive(&self, pid: u32) -> bool {
        use std::process::Command;

        // Use kill -0 to check if process exists
        match Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .output()
        {
            Ok(output) => output.status.success(),
            Err(_) => false,
        }
    }
}

/// Direct process manager for non-container execution
#[derive(Debug)]
pub struct DirectProcessManager {
    processes: Arc<Mutex<Vec<(u32, String, Vec<String>, Option<std::process::Child>)>>>, // (pid, command, args, child_handle)
    spawned_commands: Arc<Mutex<std::collections::HashSet<String>>>, // Track spawned commands
    execution_behavior: ExecutionBehavior,
}

impl DirectProcessManager {
    /// Create a new direct process manager
    pub fn new(execution_behavior: ExecutionBehavior) -> Self {
        Self {
            processes: Arc::new(Mutex::new(Vec::new(10))), // Initial capacity
            spawned_commands: Arc::new(Mutex::new(std::collections::HashSet::new())),
            execution_behavior,
        }
    }

    /// Spawn a process directly on the host
    pub fn spawn_process(&self, command: &str, args: &[&str]) -> Result<u32, UserErrValue> {
        use std::process::{Command, Stdio};

        // Create command key for tracking
        let command_key = if args.is_empty() {
            command.to_string()
        } else {
            format!("{} {}", command, args.join(" "))
        };

        // Handle duplicate protection based on execution behavior
        match &self.execution_behavior {
            ExecutionBehavior::OneShot => {
                // For OneShot mode, check if this command has already been spawned
                let mut spawned = self.spawned_commands.lock().unwrap();
                if spawned.contains(&command_key) {
                    info!("Command '{}' already spawned in OneShot mode, skipping", command_key);
                    return Err(UserErrValue::from(2)); // Use error code 2 for "already spawned"
                }
                spawned.insert(command_key.clone());
            }
            ExecutionBehavior::RestartOnDeath => {
                // For RestartOnDeath mode, allow spawning but track for restart logic
                info!("RestartOnDeath mode: spawning '{}' (will restart on death)", command_key);
            }
            ExecutionBehavior::Periodic { .. } => {
                // For Periodic mode, always allow spawning (no duplicate protection)
                info!("Periodic mode: spawning '{}' (unlimited re-spawning allowed)", command_key);
            }
        }

        let mut cmd = Command::new(command);
        let mut std_args = std::vec::Vec::new();
        for arg in args {
            std_args.push(arg.to_string());
        }
        cmd.args(std_args)
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        match cmd.spawn() {
            Ok(child) => {
                let pid = child.id();

                // Store process info with child handle
                let mut processes = self.processes.lock().unwrap();
                let mut args_vec = Vec::new(args.len());
                for arg in args {
                    args_vec.push(arg.to_string());
                }
                processes.push((pid, command.to_string(), args_vec, Some(child)));

                info!("Spawned process directly: {} (PID: {})", command, pid);
                Ok(pid)
            }
            Err(e) => {
                error!("Failed to spawn process directly: {}", e);
                Err(UserErrValue::from(1))
            }
        }
    }

    /// Monitor processes and restart dead ones in RestartOnDeath mode
    pub fn monitor_processes(&self) -> Result<(), UserErrValue> {
        match &self.execution_behavior {
            ExecutionBehavior::OneShot => {
                // For one-shot: do nothing, processes run and exit
            }
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: Check if processes have finished using Child handles, then restart
                let mut dead_processes: std::vec::Vec<(usize, String, std::vec::Vec<String>)> = std::vec::Vec::new();

                // First pass: collect dead process info using Child handles
                {
                    let mut processes = self.processes.lock().unwrap();
                    for i in 0..processes.len() {
                        let (pid, command, args, child_opt) = &mut processes[i];

                        let process_finished = if let Some(child) = child_opt {
                            match child.try_wait() {
                                Ok(Some(exit_status)) => {
                                    info!("Process '{}' (PID: {}) finished with status: {:?}", command, pid, exit_status);
                                    true
                                }
                                Ok(None) => {
                                    // Process still running
                                    false
                                }
                                Err(e) => {
                                    error!("Error checking process '{}' (PID: {}): {}", command, pid, e);
                                    true // Treat as finished if we can't check
                                }
                            }
                        } else {
                            info!("Process '{}' (PID: {}) has no child handle, treating as finished", command, pid);
                            true // No child handle, treat as finished
                        };

                        if process_finished {
                            info!("Process {} (PID: {}) has died, marking for restart", command, pid);

                            // Manually copy args since MetaVec doesn't implement Clone
                            let mut args_copy = std::vec::Vec::new();
                            for j in 0..args.len() {
                                args_copy.push(args[j].clone());
                            }

                            dead_processes.push((i, command.clone(), args_copy));
                        }
                    }
                }

                // Second pass: remove dead processes from tracking (in reverse order)
                if !dead_processes.is_empty() {
                    let mut processes = self.processes.lock().unwrap();
                    for i in 0..dead_processes.len() {
                        let (idx, _, _) = &dead_processes[dead_processes.len() - 1 - i];
                        let (pid, command, _, mut child_opt) = processes.remove(*idx);

                        // Properly wait for the child to avoid zombies
                        if let Some(mut child) = child_opt.take() {
                            match child.wait() {
                                Ok(_exit_status) => {
                                    // Process cleaned up successfully
                                }
                                Err(e) => {
                                    error!("Error waiting for process '{}' (PID: {}): {}", command, pid, e);
                                }
                            }
                        }
                    }
                }

                // Restart dead processes
                for i in 0..dead_processes.len() {
                    let (_, command, args) = &dead_processes[i];
                    let mut args_refs = std::vec::Vec::new();
                    for j in 0..args.len() {
                        args_refs.push(args[j].as_str());
                    }
                    match self.spawn_process(&command, &args_refs) {
                        Ok(new_pid) => {
                            info!("Restarted '{}' with new PID: {}", command, new_pid);
                        }
                        Err(e) => {
                            error!("Failed to restart '{}': {:?}", command, e);
                        }
                    }
                }
            }
            ExecutionBehavior::Periodic { .. } => {
                // For periodic: check for finished processes and clean up zombies
                let mut processes = self.processes.lock().unwrap();
                let mut finished_indices = std::vec::Vec::new();

                // Check each process to see if it's finished
                for i in 0..processes.len() {
                    let (pid, command, _args, child_opt) = &mut processes[i];

                    // Try to wait for the process (non-blocking)
                    if let Some(child) = child_opt {
                        match child.try_wait() {
                            Ok(Some(exit_status)) => {
                                info!("Process '{}' (PID: {}) finished with status: {:?}", command, pid, exit_status);
                                finished_indices.push(i);
                            }
                            Ok(None) => {
                                // Process is still running
                            }
                            Err(e) => {
                                error!("Error checking process '{}' (PID: {}): {}", command, pid, e);
                                finished_indices.push(i);
                            }
                        }
                    } else {
                        // No child handle, assume it's finished
                        finished_indices.push(i);
                    }
                }

                // Remove finished processes (in reverse order to maintain indices)
                for &i in finished_indices.iter().rev() {
                    let (pid, command, _, mut child_opt) = processes.remove(i);

                    // Ensure the child is properly waited for to avoid zombies
                    if let Some(mut child) = child_opt.take() {
                        match child.wait() {
                            Ok(exit_status) => {
                                info!("Cleaned up process '{}' (PID: {}) with exit status: {:?}", command, pid, exit_status);
                            }
                            Err(e) => {
                                error!("Error waiting for process '{}' (PID: {}): {}", command, pid, e);
                            }
                        }
                    }
                }

                if !finished_indices.is_empty() {
                    info!("Cleaned up {} finished processes", finished_indices.len());
                }

                // Clear spawned commands to allow re-spawning
                let mut spawned_commands = self.spawned_commands.lock().unwrap();
                spawned_commands.clear();
            }
        }
        Ok(())
    }


    /// Get count of spawned processes (note: may have exited)
    pub fn process_count(&self) -> usize {
        self.processes.lock().unwrap().len()
    }

    /// Get information about all spawned processes
    pub fn get_process_info(&self) -> Vec<(u32, String)> {
        let processes = self.processes.lock().unwrap();
        let mut result = Vec::new(processes.len());
        for (pid, command, args, _) in processes.iter() {
            if args.is_empty() {
                result.push((*pid, command.clone()));
            } else {
                let args_str = format!("[{}]", args.iter().map(|s| format!("\"{}\"", s)).collect::<std::vec::Vec<_>>().join(", "));
                result.push((*pid, format!("{} {}", command, args_str)));
            }
        }
        result
    }
}

/// Execution mode for processes
#[derive(Debug, Clone, Copy)]
enum ExecutionMode {
    /// Execute processes via Holden agent (in container)
    Container,
    /// Execute processes directly (on host)
    Direct,
}

/// Execution behavior for the orchestration
#[derive(Debug, Clone)]
pub enum ExecutionBehavior {
    /// Run processes once and exit
    OneShot,
    /// Restart processes when they die (death-based monitoring)
    RestartOnDeath,
    /// Run processes every N milliseconds (timer-based periodic execution)
    Periodic { interval_ms: u64 },
}

/// Configuration for the Holden integration example
#[derive(Debug)]
struct HoldenExampleConfig {
    socket_path: String,
    commands: Vec<(String, Vec<String>)>,
    execution_mode: ExecutionMode,
    execution_behavior: ExecutionBehavior,
    monitor_frequency_ms: u64,  // Monitoring frequency for restart-on-death mode
}

impl HoldenExampleConfig {
    /// Parse configuration from command line arguments
    fn from_args() -> Result<Self, String> {
        let std_args: std::vec::Vec<String> = env::args().collect();
        let mut args = Vec::new(std_args.len());
        for arg in std_args {
            args.push(arg);
        }

        // Check for help flag first
        if args.len() > 1 && (args[1] == "--help" || args[1] == "-h") {
            println!(
                "Usage: {} [--qm|--direct] [--once|--loop [--frequency=N]|--every=N] <command1> [args...] [-- <command2> [args...]] ...\n\n\
                Execution Mode:\n\
                  --qm          Execute processes via Holden agent (in container)\n\
                  --direct      Execute processes directly (on host) [default]\n\n\
                Execution Behavior:\n\
                  --once        Run processes once and exit [default]\n\
                  --loop        Restart processes when they die (death-based monitoring)\n\
                    --frequency=N    Monitoring frequency for --loop in milliseconds [default: 200]\n\
                  --every=N     Run processes every N milliseconds (timer-based periodic execution)\n\n\
                Examples:\n\
                  {} --direct --once echo \"Hello once!\"\n\
                  {} --qm --loop sleep 5                    # Restart when dies (200ms monitoring)\n\
                  {} --loop --frequency=50 date             # Very fast restart monitoring (50ms)\n\
                  {} --loop --frequency=1000 ping localhost # Slower restart monitoring (1s)\n\
                  {} --direct --every=5000 date             # Run every 5 seconds (5000ms)\n\
                  {} --direct --every=1000 echo             # Run every 1 second (1000ms)\n\
                  {} echo \"Hello\" -- sleep 5 -- date\n\n\
                Environment Variables:\n\
                  HOLDEN_SOCKET_PATH    Path to Holden agent socket (default: /tmp/process_orchestrator.sock)\n\n\
                For more information, see the README in src/orchestration/examples/holden_integration/",
                args[0], args[0], args[0], args[0], args[0], args[0], args[0], args[0]
            );
            std::process::exit(0);
        }

        if args.len() < 2 {
            return Err(format!(
                "Usage: {} [--qm|--direct] [--once|--loop|--every=N] <command1> [args...] [-- <command2> [args...]] ...\n\n\
                Run '{}  --help' for detailed usage information.",
                args[0], args[0]
            ));
        }

        let socket_path = env::var("HOLDEN_SOCKET_PATH")
            .unwrap_or_else(|_| "/tmp/process_orchestrator.sock".to_string());

        // Parse execution mode and behavior flags
        let mut execution_mode = ExecutionMode::Direct; // Default to direct execution
        let mut execution_behavior = ExecutionBehavior::OneShot; // Default to one-shot
        let mut monitor_frequency_ms = 200u64; // Default monitoring frequency for restart-on-death
        let mut command_start_idx = 1;
        let mut behavior_set = false; // Track if behavior has been explicitly set

        // Parse flags in order
        let mut idx = 1;
        while idx < args.len() {
            let arg = &args[idx];
            if arg == "--help" || arg == "-h" {
                // Help flag already handled above, but skip it if encountered again
                idx += 1;
            } else if arg == "--qm" {
                execution_mode = ExecutionMode::Container;
                idx += 1;
            } else if arg == "--direct" {
                execution_mode = ExecutionMode::Direct;
                idx += 1;
            } else if arg == "--once" {
                if behavior_set {
                    return Err("Cannot specify multiple execution behaviors (--once, --loop, --every)".to_string());
                }
                execution_behavior = ExecutionBehavior::OneShot;
                behavior_set = true;
                idx += 1;
            } else if arg == "--loop" {
                if behavior_set {
                    return Err("Cannot specify multiple execution behaviors (--once, --loop, --every)".to_string());
                }
                execution_behavior = ExecutionBehavior::RestartOnDeath;
                behavior_set = true;
                idx += 1;
            } else if arg.starts_with("--every=") {
                if behavior_set {
                    return Err("Cannot specify multiple execution behaviors (--once, --loop, --every)".to_string());
                }
                let interval_str = &arg[8..]; // Skip "--every="
                match interval_str.parse::<u64>() {
                    Ok(interval) if interval > 0 => {
                        execution_behavior = ExecutionBehavior::Periodic { interval_ms: interval };
                        behavior_set = true;
                        idx += 1;
                    }
                    _ => {
                        return Err(format!("Invalid --every value: '{}'. Must be a positive integer (milliseconds).", interval_str));
                    }
                }
            } else if arg.starts_with("--frequency=") {
                // --frequency can only be used with --loop behavior
                if !matches!(execution_behavior, ExecutionBehavior::RestartOnDeath) {
                    return Err("--frequency can only be used with --loop behavior".to_string());
                }
                let freq_str = &arg[12..]; // Skip "--frequency="
                match freq_str.parse::<u64>() {
                    Ok(frequency) if frequency > 0 => {
                        monitor_frequency_ms = frequency;
                        idx += 1;
                    }
                    _ => {
                        return Err(format!("Invalid --frequency value: '{}'. Must be a positive integer (milliseconds).", freq_str));
                    }
                }
            } else {
                // Not a flag, this is the start of commands
                command_start_idx = idx;
                break;
            }
        }

        // Ensure we have commands after parsing flags
        if args.len() <= command_start_idx {
            return Err("No commands provided after flags".to_string());
        }

        // Parse commands - simple space-separated for this example
        let mut commands = Vec::new(10); // Initial capacity for 10 commands

        for i in command_start_idx..args.len() {
            let arg = &args[i];
            if arg.contains(' ') {
                // Command with arguments
                let mut parts = Vec::new(10);
                for part in arg.split_whitespace() {
                    parts.push(part.to_string());
                }
                if !parts.is_empty() {
                    let command = parts[0].clone();
                    let mut cmd_args = Vec::new(parts.len().saturating_sub(1));
                    for i in 1..parts.len() {
                        cmd_args.push(parts[i].clone());
                    }
                    commands.push((command, cmd_args));
                }
            } else {
                // Single command with no arguments
                commands.push((arg.clone(), Vec::new(0))); // Empty args vec
            }
        }

        if commands.is_empty() {
            return Err("No valid commands provided".to_string());
        }

        Ok(Self {
            socket_path,
            commands,
            execution_mode,
            execution_behavior,
            monitor_frequency_ms,
        })
    }
}

/// Create an orchestration design supporting both execution modes
fn create_orchestration_design(config: &HoldenExampleConfig) -> Result<Design, CommonErrors> {
    let mut design = Design::new("ProcessOrchestrationExample".into(), DesignConfig::default());

    match config.execution_mode {
        ExecutionMode::Container => {
            // Create Holden process manager
            let holden_config = HoldenConfig {
                socket_path: config.socket_path.clone(),
                auto_restart: matches!(config.execution_behavior, ExecutionBehavior::RestartOnDeath),
                timeout_ms: 5000,
            };

            let manager = Arc::new(Mutex::new(
                HoldenProcessManager::new(holden_config, config.execution_behavior.clone())?
            ));

            create_holden_orchestration_actions(&mut design, &manager, config)?;
        }
        ExecutionMode::Direct => {
            // Create direct process manager
            let manager = Arc::new(Mutex::new(DirectProcessManager::new(config.execution_behavior.clone())));
            create_direct_orchestration_actions(&mut design, &manager, config)?;
        }
    }

    Ok(design)
}

/// Create Holden-based orchestration actions
#[allow(unused_assignments)]
fn create_holden_orchestration_actions(
    design: &mut Design,
    manager: &Arc<Mutex<HoldenProcessManager>>,
    config: &HoldenExampleConfig,
) -> Result<(), CommonErrors> {

    // Register Holden-based actions for each command
    for (i, (command, args)) in config.commands.iter().enumerate() {
        let spawn_tag = format!("holden_spawn_{}", i);
        let mgr_clone = Arc::clone(&manager);
        let cmd_clone = command.clone();
        // Convert to std::vec::Vec for thread safety
        let args_clone: std::vec::Vec<String> = args.iter().cloned().collect();

        design.register_invoke_method_async(
            spawn_tag.into(),
            mgr_clone,
            move |manager| {
                let cmd = cmd_clone.clone();
                let args = args_clone.clone();
                async move {
                    let mut args_refs = Vec::new(args.len());
                    for i in 0..args.len() {
                        args_refs.push(args[i].as_str());
                    }
                    match manager.lock().unwrap().spawn_process(&cmd, &args_refs) {
                        Ok(pid) => {
                            info!("Successfully spawned '{}' via Holden (PID: {})", cmd, pid);
                            Ok(())
                        }
                        Err(e) => {
                            error!("Failed to spawn '{}' via Holden: {:?}", cmd, e);
                            Err(e)
                        }
                    }
                }
            }
        )?;
    }

    // Register monitoring action
    design.register_invoke_method(
        "process_monitor".into(),
        Arc::clone(&manager),
        |manager| {
            manager.monitor_processes()
        }
    )?;

    // Register status reporting action
    design.register_invoke_method(
        "process_status".into(),
        Arc::clone(&manager),
        |manager| {
            let count = manager.process_count();
            let processes = manager.get_process_info();

            info!("=== Holden Process Status ===");
            info!("Active processes: {}", count);

            for i in 0..processes.len() {
                let (pid, info) = &processes[i];
                info!("  PID {}: {}", pid, info);
            }

            if count == 0 {
                info!("  (No active processes)");
            }

            Ok(())
        }
    )?;

    // Register test action to verify Holden connectivity
    design.register_invoke_method(
        "holden_connectivity_test".into(),
        Arc::clone(&manager),
        |manager| {
            manager.test_connectivity()
        }
    )?;

    // Register termination action for OneShot mode
    if matches!(config.execution_behavior, ExecutionBehavior::OneShot) {
        design.register_invoke_fn("oneshot_complete".into(), || {
            info!("OneShot execution completed. Program will exit.");
            std::process::exit(0);
        })?;
    }

    // Register events based on execution behavior
    match &config.execution_behavior {
        ExecutionBehavior::OneShot => {
            // For one-shot: no events needed, just sequential execution
        }
        ExecutionBehavior::RestartOnDeath => {
            // For restart-on-death: monitoring loop events
            design.register_event("holden_monitor_loop".into())?;
        }
        ExecutionBehavior::Periodic { .. } => {
            // For periodic: single timer-based event
            design.register_event("holden_periodic_cycle".into())?;
        }
    }

    // Create the main orchestration program based on execution behavior
    let commands_count = config.commands.len();
    let behavior = config.execution_behavior.clone();

    design.add_program("HoldenIntegrationProgram", move |design_instance, builder| {
        let mut binding = SequenceBuilder::new();
        #[allow(unused_assignments)]
        let mut sequence = &mut binding;

        match &behavior {
            ExecutionBehavior::OneShot => {
                // For one-shot: simple sequential execution without events
                sequence = sequence
                    // 1. Initialize and test connectivity
                    .with_step(Invoke::from_design("holden_connectivity_test", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance));

                // 2. Spawn all processes sequentially
                for i in 0..commands_count {
                    let spawn_action = format!("holden_spawn_{}", i);
                    sequence = sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                // 3. Final status and termination
                sequence = sequence
                    .with_step(Invoke::from_design("process_status", design_instance))
                    .with_step(Invoke::from_design("oneshot_complete", design_instance));
            }
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: separate start action from run action
                // Initial spawning will happen in start_action
                sequence = sequence
                    // Timer-driven monitoring cycle (restart happens inside monitor_processes)
                    .with_step(SyncBuilder::from_design("holden_monitor_loop", design_instance))
                    .with_step(Invoke::from_design("process_monitor", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance));
            }
            ExecutionBehavior::Periodic { .. } => {
                // For periodic: simple single cycle (timer will repeat automatically)
                sequence = sequence
                    // 1. One-time initialization
                    .with_step(Invoke::from_design("holden_connectivity_test", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance))

                    // 2. Single periodic cycle - timer events will repeat this naturally
                    .with_step(SyncBuilder::from_design("holden_periodic_cycle", design_instance));

                // Spawn all processes when timer triggers
                for i in 0..commands_count {
                    let spawn_action = format!("holden_spawn_{}", i);
                    sequence = sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                // Show status after spawning
                sequence = sequence
                    .with_step(Invoke::from_design("process_status", design_instance));
            }
        }

        let builder_with_actions = match &behavior {
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: use start action for initial spawn
                let mut start_binding = SequenceBuilder::new();
                let mut start_sequence = &mut start_binding;

                start_sequence = start_sequence
                    .with_step(Invoke::from_design("holden_connectivity_test", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance));

                // Add initial spawn actions to start sequence
                for i in 0..commands_count {
                    let spawn_action = format!("holden_spawn_{}", i);
                    start_sequence = start_sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                start_sequence = start_sequence.with_step(Invoke::from_design("process_status", design_instance));

                builder
                    .with_start_action(start_binding.build())
                    .with_run_action(binding.build())
            }
            _ => {
                builder
                    .with_start_action(Invoke::from_design("process_status", design_instance))
                    .with_run_action(binding.build())
            }
        };

        builder_with_actions
            .with_stop_action(
                Invoke::from_design("process_status", design_instance),
                Duration::from_secs(2)
            )
            .with_shutdown_event("HoldenShutdown".into());

        Ok(())
    });

    Ok(())
}

/// Create direct process orchestration actions
#[allow(unused_assignments)]
fn create_direct_orchestration_actions(
    design: &mut Design,
    manager: &Arc<Mutex<DirectProcessManager>>,
    config: &HoldenExampleConfig,
) -> Result<(), CommonErrors> {
    // Register direct spawn actions for each command
    for (i, (command, args)) in config.commands.iter().enumerate() {
        let spawn_tag = format!("direct_spawn_{}", i);
        let mgr_clone = Arc::clone(&manager);
        let cmd_clone = command.clone();
        // Convert to std::vec::Vec for thread safety
        let args_clone: std::vec::Vec<String> = args.iter().cloned().collect();

        design.register_invoke_method_async(
            spawn_tag.into(),
            mgr_clone,
            move |manager| {
                let cmd = cmd_clone.clone();
                let args = args_clone.clone();
                async move {
                    let mut args_refs = Vec::new(args.len());
                    for i in 0..args.len() {
                        args_refs.push(args[i].as_str());
                    }
                    match manager.lock().unwrap().spawn_process(&cmd, &args_refs) {
                        Ok(pid) => {
                            info!("Successfully spawned '{}' directly (PID: {})", cmd, pid);
                            Ok(())
                        }
                        Err(e) => {
                            // Check if this is an "already spawned" error (code 2)
                            if *e == 2 {
                                // This is expected in OneShot mode when called multiple times
                                Ok(())
                            } else {
                                error!("Failed to spawn '{}' directly: {:?}", cmd, e);
                                Err(e)
                            }
                        }
                    }
                }
            }
        )?;
    }

    // Register monitoring action (no-op for direct processes)
    design.register_invoke_method(
        "process_monitor".into(),
        Arc::clone(&manager),
        |manager| {
            manager.monitor_processes()
        }
    )?;

    // Register status reporting action
    design.register_invoke_method(
        "process_status".into(),
        Arc::clone(&manager),
        |manager| {
            let count = manager.process_count();
            let processes = manager.get_process_info();

            info!("=== Direct Process Status ===");
            info!("Spawned processes: {}", count);

            for i in 0..processes.len() {
                let (pid, info) = &processes[i];
                info!("  PID {}: {}", pid, info);
            }

            if count == 0 {
                info!("  (No processes spawned)");
            }

            Ok(())
        }
    )?;

    // Register termination action for OneShot mode
    if matches!(config.execution_behavior, ExecutionBehavior::OneShot) {
        design.register_invoke_fn("oneshot_complete".into(), || {
            info!("OneShot execution completed. Program will exit.");
            std::process::exit(0);
        })?;
    }

    // Register events based on execution behavior
    match &config.execution_behavior {
        ExecutionBehavior::OneShot => {
            // For one-shot: no events needed, just sequential execution
        }
        ExecutionBehavior::RestartOnDeath => {
            // For restart-on-death: monitoring loop events
            design.register_event("process_monitor_loop".into())?;
        }
        ExecutionBehavior::Periodic { .. } => {
            // For periodic: single timer-based event
            design.register_event("process_periodic_cycle".into())?;
        }
    }

    // Create the main orchestration program based on execution behavior
    let commands_count = config.commands.len();
    let behavior = config.execution_behavior.clone();

    design.add_program("DirectProcessProgram", move |design_instance, builder| {
        let mut binding = SequenceBuilder::new();
        #[allow(unused_assignments)]
        let mut sequence = &mut binding;

        match &behavior {
            ExecutionBehavior::OneShot => {
                // For one-shot: simple sequential execution without events
                sequence = sequence
                    // 1. Initialize
                    .with_step(Invoke::from_design("process_status", design_instance));

                // 2. Spawn all processes sequentially
                for i in 0..commands_count {
                    let spawn_action = format!("direct_spawn_{}", i);
                    sequence = sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                // 3. Final status and termination
                sequence = sequence
                    .with_step(Invoke::from_design("process_status", design_instance))
                    .with_step(Invoke::from_design("oneshot_complete", design_instance));
            }
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: separate start action from run action
                // Initial spawning will happen in start_action
                sequence = sequence
                    // Timer-driven monitoring cycle (restart happens inside monitor_processes)
                    .with_step(SyncBuilder::from_design("process_monitor_loop", design_instance))
                    .with_step(Invoke::from_design("process_monitor", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance));
            }
            ExecutionBehavior::Periodic { .. } => {
                // For periodic: simple single cycle (timer will repeat automatically)
                sequence = sequence
                    // 1. One-time initialization
                    .with_step(Invoke::from_design("process_status", design_instance))

                    // 2. Single periodic cycle - timer events will repeat this naturally
                    .with_step(SyncBuilder::from_design("process_periodic_cycle", design_instance));

                // Spawn all processes when timer triggers
                for i in 0..commands_count {
                    let spawn_action = format!("direct_spawn_{}", i);
                    sequence = sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                // Monitor and clean up after spawning
                sequence = sequence
                    .with_step(Invoke::from_design("process_monitor", design_instance))
                    .with_step(Invoke::from_design("process_status", design_instance));
            }
        }

        let builder_with_actions = match &behavior {
            ExecutionBehavior::RestartOnDeath => {
                // For restart-on-death: use start action for initial spawn
                let mut start_binding = SequenceBuilder::new();
                let mut start_sequence = &mut start_binding;

                start_sequence = start_sequence.with_step(Invoke::from_design("process_status", design_instance));

                // Add initial spawn actions to start sequence
                for i in 0..commands_count {
                    let spawn_action = format!("direct_spawn_{}", i);
                    start_sequence = start_sequence.with_step(Invoke::from_design(&spawn_action, design_instance));
                }

                start_sequence = start_sequence.with_step(Invoke::from_design("process_status", design_instance));

                builder
                    .with_start_action(start_binding.build())
                    .with_run_action(binding.build())
            }
            _ => {
                builder
                    .with_start_action(Invoke::from_design("process_status", design_instance))
                    .with_run_action(binding.build())
            }
        };

        builder_with_actions
            .with_stop_action(
                Invoke::from_design("process_status", design_instance),
                Duration::from_secs(1)
            )
            .with_shutdown_event("ProcessShutdown".into());

        Ok(())
    });

    Ok(())
}

fn main() {
    // Parse command line arguments
    let config = match HoldenExampleConfig::from_args() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Error: {}", e);
            std::process::exit(1);
        }
    };

    println!("Process Orchestration Example");
    println!("=============================");
    match config.execution_mode {
        ExecutionMode::Container => {
            println!("Execution mode: Container (via Holden agent)");
            println!("Socket path: {}", config.socket_path);
        }
        ExecutionMode::Direct => {
            println!("Execution mode: Direct (on host)");
        }
    }
    match &config.execution_behavior {
        ExecutionBehavior::OneShot => {
            println!("Execution behavior: One-shot (run once and exit)");
        }
        ExecutionBehavior::RestartOnDeath => {
            println!("Execution behavior: Restart on death (monitor and restart when processes die)");
        }
        ExecutionBehavior::Periodic { interval_ms } => {
            if *interval_ms >= 1000 && *interval_ms % 1000 == 0 {
                println!("Execution behavior: Periodic (run every {} seconds)", *interval_ms / 1000);
            } else {
                println!("Execution behavior: Periodic (run every {}ms)", interval_ms);
            }
        }
    }
    println!("Commands to orchestrate:");

    for (i, (command, args)) in config.commands.iter().enumerate() {
        if args.is_empty() {
            println!("  {}: {}", i + 1, command);
        } else {
            let args_str = format!("[{}]", args.iter().map(|s| format!("\"{}\"", s)).collect::<std::vec::Vec<_>>().join(", "));
            println!("  {}: {} {}", i + 1, command, args_str);
        }
    }

    println!();

    // Setup logging
    let mut logger = TracingLibraryBuilder::new()
        .global_log_level(Level::INFO)
        .enable_tracing(TraceScope::AppScope)
        .enable_logging(true)
        .build();

    logger.init_log_trace();

    // Create async runtime
    let worker_count = match &config.execution_behavior {
        ExecutionBehavior::OneShot => 1,                        // Single worker for one-shot execution
        ExecutionBehavior::RestartOnDeath => 2,                 // Two workers for restart-on-death monitoring
        ExecutionBehavior::Periodic { .. } => 3,                // Multiple workers for periodic execution
    };

    let (builder, _engine_id) = AsyncRuntimeBuilder::new().with_engine(
        ExecutionEngineBuilder::new()
            .task_queue_size(512)
            .workers(worker_count),
    );

    let mut runtime = builder.build().unwrap();

    // Build orchestration
    let mut orch = Orchestration::new()
        .add_design(create_orchestration_design(&config)
            .expect("Failed to create orchestration design"))
        .design_done();

    // Configure deployment based on execution mode and behavior
    let mut deployment = orch.get_deployment_mut();

    match config.execution_mode {
        ExecutionMode::Container => {
            match &config.execution_behavior {
                ExecutionBehavior::OneShot => {
                    // For one-shot: no events needed, just sequential execution
                }
                ExecutionBehavior::RestartOnDeath => {
                    // For restart-on-death: use timer events for monitoring (configurable frequency for responsive restarts)
                    deployment
                        .bind_events_as_timer(&["holden_monitor_loop".into()], Duration::from_millis(config.monitor_frequency_ms))
                        .expect("Failed to bind holden_monitor_loop event");
                }
                ExecutionBehavior::Periodic { interval_ms } => {
                    // For periodic: use single timer event at user-specified interval
                    deployment
                        .bind_events_as_timer(&["holden_periodic_cycle".into()], Duration::from_millis(*interval_ms))
                        .expect("Failed to bind holden_periodic_cycle event");
                }
            }

            deployment
                .bind_shutdown_event_as_local("HoldenShutdown".into())
                .expect("Failed to bind shutdown event");
        }
        ExecutionMode::Direct => {
            match &config.execution_behavior {
                ExecutionBehavior::OneShot => {
                    // For one-shot: no events needed, just sequential execution
                }
                ExecutionBehavior::RestartOnDeath => {
                    // For restart-on-death: use timer events for monitoring (configurable frequency for responsive restarts)
                    deployment
                        .bind_events_as_timer(&["process_monitor_loop".into()], Duration::from_millis(config.monitor_frequency_ms))
                        .expect("Failed to bind process_monitor_loop event");
                }
                ExecutionBehavior::Periodic { interval_ms } => {
                    // For periodic: use single timer event at user-specified interval
                    deployment
                        .bind_events_as_timer(&["process_periodic_cycle".into()], Duration::from_millis(*interval_ms))
                        .expect("Failed to bind process_periodic_cycle event");
                }
            }

            deployment
                .bind_shutdown_event_as_local("ProcessShutdown".into())
                .expect("Failed to bind shutdown event");
        }
    }

    // Create program manager
    let mut program_manager = orch.into_program_manager().unwrap();
    let mut programs = program_manager.get_programs();

    // Get shutdown notifier based on execution mode
    let shutdown_event = match config.execution_mode {
        ExecutionMode::Container => "HoldenShutdown".into(),
        ExecutionMode::Direct => "ProcessShutdown".into(),
    };

    let mut shutdown = program_manager
        .get_shutdown_notifier(shutdown_event)
        .expect("Failed to get shutdown notifier");

    // Run the orchestration
    let mode_str = match config.execution_mode {
        ExecutionMode::Container => "container (Holden)",
        ExecutionMode::Direct => "direct",
    };
    info!("Starting {} orchestration...", mode_str);

    let _result = runtime.block_on(async move {
        if let Some(mut program) = programs.pop() {
            let result = program.run().await;
            info!("Process orchestration program completed with result: {:?}", result);

            // For non-OneShot modes, keep the program alive to let events continue
            match &config.execution_behavior {
                ExecutionBehavior::OneShot => {
                    // One-shot mode exits after completion
                }
                ExecutionBehavior::RestartOnDeath => {
                    info!("RestartOnDeath mode: keeping program alive for death monitoring...");

                    // In restart-on-death mode, we want to keep the program running indefinitely
                    // The timer events will continue to trigger the monitoring actions
                    loop {
                        std::thread::sleep(std::time::Duration::from_secs(1));
                    }
                }
                ExecutionBehavior::Periodic { interval_ms } => {
                    if *interval_ms >= 1000 && *interval_ms % 1000 == 0 {
                        info!("Periodic mode: keeping program alive for timer events (interval: {}s)...", *interval_ms / 1000);
                    } else {
                        info!("Periodic mode: keeping program alive for timer events (interval: {}ms)...", interval_ms);
                    }

                    // In periodic mode, we want to keep the program running indefinitely
                    // The timer events will continue to trigger the spawn and monitor actions
                    loop {
                        std::thread::sleep(std::time::Duration::from_secs(1));
                    }
                }
            }
        }

        Ok(0)
    });

    // Shutdown
    info!("Shutting down {} orchestration...", mode_str);
    let _ = shutdown.shutdown();

    info!("Process orchestration example finished.");
}