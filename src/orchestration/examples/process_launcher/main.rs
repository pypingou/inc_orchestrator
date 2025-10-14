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

//! # Process Launcher Example
//!
//! This example demonstrates how to use the inc_orchestrator framework to launch
//! and manage external processes specified via command-line arguments.
//!
//! ## Usage
//!
//! ```bash
//! cargo run --example process_launcher -- <command> [args...]
//! ```
//!
//! Examples:
//! ```bash
//! cargo run --example process_launcher -- echo "Hello World"
//! cargo run --example process_launcher -- ls -la
//! cargo run --example process_launcher -- sleep 5
//! ```

use async_runtime::{
    runtime::async_runtime::AsyncRuntimeBuilder,
    scheduler::execution_engine::ExecutionEngineBuilder,
};
use core::time::Duration;
use foundation::prelude::*;
use logging_tracing::{TraceScope, TracingLibraryBuilder};
use orchestration::{
    actions::action::UserErrValue,
    api::{design::Design, Orchestration},
    common::DesignConfig,
    prelude::*,
};
use std::{
    env,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};

/// Configuration for the process to be launched
#[derive(Debug)]
struct ProcessConfig {
    command: String,
    args: Vec<String>,
}

impl ProcessConfig {
    /// Parse command line arguments into a ProcessConfig
    fn from_args() -> Result<Self, String> {
        let args: std::vec::Vec<String> = env::args().collect();

        if args.len() < 2 {
            return Err("Usage: process_launcher <command> [args...]".to_string());
        }

        let command = args[1].clone();
        let process_args = if args.len() > 2 {
            let mut vec = Vec::new(args.len() - 2);
            for arg in &args[2..] {
                vec.push(arg.clone());
            }
            vec
        } else {
            Vec::new(0)
        };

        Ok(ProcessConfig {
            command,
            args: process_args,
        })
    }
}

/// Process manager that handles launching and monitoring external processes
#[derive(Debug)]
struct ProcessManager {
    command: String,
    args: Vec<String>,
    process_count: usize,
}

impl ProcessManager {
    fn new(config: ProcessConfig) -> Self {
        Self {
            command: config.command,
            args: config.args,
            process_count: 0,
        }
    }

    /// Launch the configured process synchronously
    fn launch_process(&mut self) -> Result<(), UserErrValue> {
        self.process_count += 1;
        let instance_id = self.process_count;

        info!(
            "Launching process #{}: {} with args: [args]",
            instance_id, self.command
        );

        let mut cmd = Command::new(&self.command);
        // Convert to std::vec::Vec for args
        let std_args: std::vec::Vec<String> = self.args.iter().cloned().collect();
        cmd.args(std_args)
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        match cmd.status() {
            Ok(status) => {
                if status.success() {
                    info!("Process #{} completed successfully", instance_id);
                    Ok(())
                } else {
                    let code = status.code().unwrap_or(-1);
                    error!("Process #{} failed with exit code: {}", instance_id, code);
                    Err(UserErrValue::from(code.abs() as u64))
                }
            }
            Err(e) => {
                error!("Failed to execute process #{}: {}", instance_id, e);
                Err(UserErrValue::from(1))
            }
        }
    }

    /// Get process information
    fn get_process_info(&self) -> String {
        format!("{} [with args]", self.command)
    }
}

/// Create the design for process launching orchestration
fn create_process_launcher_design(config: ProcessConfig) -> Result<Design, CommonErrors> {
    let mut design = Design::new("ProcessLauncher".into(), DesignConfig::default());

    // Create shared process manager
    let process_manager = Arc::new(Mutex::new(ProcessManager::new(config)));

    // Register synchronous process launch action
    let _launch_tag = design.register_invoke_method(
        "launch_process".into(),
        Arc::clone(&process_manager),
        |manager| manager.launch_process(),
    )?;

    // Register process info action
    let info_tag = design.register_invoke_method(
        "process_info".into(),
        Arc::clone(&process_manager),
        |manager| {
            let info = manager.get_process_info();
            info!("Process info: {}", info);
            Ok(())
        },
    )?;

    // Register events
    let _start_event_tag = design.register_event("start_process".into())?;
    let _cleanup_event_tag = design.register_event("cleanup".into())?;

    // Create the main program
    design.add_program("ProcessLauncherProgram", move |design_instance, builder| {
        builder
            .with_run_action(
                SequenceBuilder::new()
                    // Wait for start event
                    .with_step(SyncBuilder::from_design("start_process", design_instance))
                    // Show process info
                    .with_step(Invoke::from_design("process_info", design_instance))
                    // Launch the process
                    .with_step(Invoke::from_design("launch_process", design_instance))
                    // Wait for cleanup event
                    .with_step(SyncBuilder::from_design("cleanup", design_instance))
                    .build(),
            )
            .with_start_action(Invoke::from_design("process_info", design_instance))
            .with_stop_action(
                Invoke::from_tag(&info_tag, design_instance.config()),
                Duration::from_secs(2),
            )
            .with_shutdown_event("ProcessShutdown".into());

        Ok(())
    });

    // Create a concurrent program for demonstration
    design.add_program("ConcurrentProcessProgram", move |design_instance, builder| {
        builder.with_run_action(
            SequenceBuilder::new()
                .with_step(SyncBuilder::from_design("start_process", design_instance))
                .with_step(
                    ConcurrencyBuilder::new()
                        .with_branch(Invoke::from_design("launch_process", design_instance))
                        .with_branch(Invoke::from_design("process_info", design_instance))
                        .build(design_instance),
                )
                .with_step(SyncBuilder::from_design("cleanup", design_instance))
                .build(),
        );

        Ok(())
    });

    Ok(design)
}

fn main() {
    // Parse command line arguments
    let config = match ProcessConfig::from_args() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Error: {}", e);
            std::process::exit(1);
        }
    };

    println!("Process Launcher - Orchestrating: {} {:?}", config.command, config.args);

    // Setup logging
    let mut logger = TracingLibraryBuilder::new()
        .global_log_level(Level::INFO)
        .enable_tracing(TraceScope::AppScope)
        .enable_logging(true)
        .build();

    logger.init_log_trace();

    // Create async runtime
    let (builder, _engine_id) = AsyncRuntimeBuilder::new().with_engine(
        ExecutionEngineBuilder::new()
            .task_queue_size(256)
            .workers(2),
    );

    let mut runtime = builder.build().unwrap();

    // Build orchestration
    let mut orch = Orchestration::new()
        .add_design(create_process_launcher_design(config).expect("Failed to create design"))
        .design_done();

    // Configure deployment
    let mut deployment = orch.get_deployment_mut();

    // Bind events as timers with short intervals for demonstration
    deployment
        .bind_events_as_timer(&["start_process".into()], Duration::from_millis(100))
        .expect("Failed to bind start event to timer");

    deployment
        .bind_events_as_timer(&["cleanup".into()], Duration::from_millis(2000))
        .expect("Failed to bind cleanup event to timer");

    deployment
        .bind_shutdown_event_as_local("ProcessShutdown".into())
        .expect("Failed to bind shutdown event");

    // Create program manager
    let mut program_manager = orch.into_program_manager().unwrap();
    let mut programs = program_manager.get_programs();

    // Get shutdown notifier
    let mut shutdown = program_manager
        .get_shutdown_notifier("ProcessShutdown".into())
        .expect("Failed to get shutdown notifier");

    // Run the program in the runtime (similar to basic.rs example)
    let _result = runtime.block_on(async move {
        if let Some(mut program) = programs.pop() {
            info!("Starting process launcher program...");
            let result = program.run().await;
            info!("Process launcher program finished with result: {:?}", result);

            // Run concurrent program if there's another one
            if let Some(mut concurrent_program) = programs.pop() {
                info!("Running concurrent process program...");
                let concurrent_result = concurrent_program.run_n(1).await;
                info!("Concurrent program finished with result: {:?}", concurrent_result);
            }
        }

        Ok(0)
    });

    // Shutdown after the async block to avoid Send trait issues
    info!("Shutting down orchestration...");
    let _ = shutdown.shutdown();

    info!("Process launcher finished.");
}