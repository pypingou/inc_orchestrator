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

//! pidfd-based Process Monitor
//!
//! This module provides Linux pidfd-based process monitoring capabilities
//! for integration with the Holden agent and inc_orchestrator.

use foundation::prelude::*;
use orchestration::prelude::UserErrValue;
// Use direct imports from async_runtime modules
use std::os::unix::io::RawFd;
use std::collections::HashMap;

/// Linux pidfd monitor for process death detection
#[derive(Debug)]
pub struct PidfdMonitor {
    /// Map of pidfd -> process info
    processes: HashMap<RawFd, ProcessInfo>,
    /// Poll file descriptors array
    poll_fds: Vec<libc::pollfd>,
    /// Whether monitoring is enabled
    enabled: bool,
}

/// Information about a monitored process
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct ProcessInfo {
    pidfd: RawFd,
    command: String,
    added_time: std::time::SystemTime,
}

impl PidfdMonitor {
    /// Create a new pidfd monitor
    pub fn new() -> Self {
        Self {
            processes: HashMap::new(),
            poll_fds: Vec::new(10), // Initial capacity for 10 processes
            enabled: true,
        }
    }

    /// Add a process for monitoring
    pub fn add_process(&mut self, pidfd: RawFd) -> Result<(), UserErrValue> {
        self.add_process_with_info(pidfd, "unknown".to_string())
    }

    /// Add a process with command information
    pub fn add_process_with_info(&mut self, pidfd: RawFd, command: String) -> Result<(), UserErrValue> {
        if self.processes.contains_key(&pidfd) {
            return Err(UserErrValue::from(1)); // Already monitoring this pidfd
        }

        let process_info = ProcessInfo {
            pidfd,
            command: command.clone(),
            added_time: std::time::SystemTime::now(),
        };

        // Add to processes map
        self.processes.insert(pidfd, process_info);

        // Add to poll array
        let poll_fd = libc::pollfd {
            fd: pidfd,
            events: libc::POLLIN, // Process death shows as readable
            revents: 0,
        };
        self.poll_fds.push(poll_fd);

        info!("Added process for pidfd monitoring: {} (fd: {})", command, pidfd);
        Ok(())
    }

    /// Remove a process from monitoring
    pub fn remove_process(&mut self, pidfd: RawFd) -> Result<(), UserErrValue> {
        if !self.processes.contains_key(&pidfd) {
            return Err(UserErrValue::from(2)); // Not monitoring this pidfd
        }

        // Remove from processes map
        let process_info = self.processes.remove(&pidfd).unwrap();

        // Remove from poll array (manual retain since foundation Vec doesn't have retain)
        let mut i = 0;
        while i < self.poll_fds.len() {
            if self.poll_fds[i].fd == pidfd {
                self.poll_fds.remove(i);
            } else {
                i += 1;
            }
        }

        // Close the pidfd
        unsafe {
            libc::close(pidfd);
        }

        info!("Removed process from pidfd monitoring: {} (fd: {})", process_info.command, pidfd);
        Ok(())
    }

    /// Check for process deaths (non-blocking)
    pub fn check_for_deaths(&mut self) -> Result<Option<RawFd>, UserErrValue> {
        if !self.enabled || self.poll_fds.is_empty() {
            return Ok(None);
        }

        // Non-blocking poll (timeout = 0)
        let result = unsafe {
            libc::poll(
                self.poll_fds.as_mut_ptr(),
                self.poll_fds.len() as libc::nfds_t,
                0 // Non-blocking
            )
        };

        if result < 0 {
            let errno = unsafe { *libc::__errno_location() };
            if errno == libc::EINTR {
                return Ok(None); // Interrupted, try again later
            }
            error!("poll() failed: {}", errno);
            return Err(UserErrValue::from(3));
        }

        if result == 0 {
            return Ok(None); // No events
        }

        // Check which process died
        for i in 0..self.poll_fds.len() {
            let poll_fd = &self.poll_fds[i];
            if poll_fd.revents & libc::POLLIN != 0 {
                let dead_pidfd = poll_fd.fd;

                if let Some(process_info) = self.processes.get(&dead_pidfd) {
                    info!("Process died: {} (pidfd: {})", process_info.command, dead_pidfd);
                }

                // Remove the dead process from monitoring
                self.remove_process(dead_pidfd)?;

                return Ok(Some(dead_pidfd));
            }
        }

        Ok(None)
    }

    /// Block until a process dies
    #[allow(dead_code)]
    pub fn wait_for_death(&mut self, timeout_ms: i32) -> Result<Option<RawFd>, UserErrValue> {
        if !self.enabled || self.poll_fds.is_empty() {
            return Ok(None);
        }

        let result = unsafe {
            libc::poll(
                self.poll_fds.as_mut_ptr(),
                self.poll_fds.len() as libc::nfds_t,
                timeout_ms
            )
        };

        if result < 0 {
            let errno = unsafe { *libc::__errno_location() };
            if errno == libc::EINTR {
                return Ok(None); // Interrupted
            }
            error!("poll() failed: {}", errno);
            return Err(UserErrValue::from(3));
        }

        if result == 0 {
            return Ok(None); // Timeout
        }

        // Check which process died
        for i in 0..self.poll_fds.len() {
            let poll_fd = &self.poll_fds[i];
            if poll_fd.revents & libc::POLLIN != 0 {
                let dead_pidfd = poll_fd.fd;

                if let Some(process_info) = self.processes.get(&dead_pidfd) {
                    info!("Process died: {} (pidfd: {})", process_info.command, dead_pidfd);
                }

                // Remove the dead process from monitoring
                self.remove_process(dead_pidfd)?;

                return Ok(Some(dead_pidfd));
            }
        }

        Ok(None)
    }

    /// Get count of monitored processes
    #[allow(dead_code)]
    pub fn process_count(&self) -> usize {
        self.processes.len()
    }

    /// Enable or disable monitoring
    #[allow(dead_code)]
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if enabled {
            info!("pidfd monitoring enabled");
        } else {
            info!("pidfd monitoring disabled");
        }
    }

    /// Check if monitoring is enabled
    #[allow(dead_code)]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Get information about all monitored processes
    #[allow(dead_code)]
    pub fn get_process_info(&self) -> Vec<(RawFd, String, std::time::SystemTime)> {
        let mut result = Vec::new(self.processes.len());
        for info in self.processes.values() {
            result.push((info.pidfd, info.command.clone(), info.added_time));
        }
        result
    }

    /// Clean up all monitored processes
    pub fn cleanup(&mut self) {
        let mut pidfds = Vec::new(self.processes.len());
        for pidfd in self.processes.keys() {
            pidfds.push(*pidfd);
        }

        for i in 0..pidfds.len() {
            let pidfd = pidfds[i];
            let _ = self.remove_process(pidfd);
        }

        self.processes.clear();
        self.poll_fds.clear();

        info!("Cleaned up all monitored processes");
    }
}

impl Drop for PidfdMonitor {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Async-compatible pidfd monitor
#[allow(dead_code)]
pub struct AsyncPidfdMonitor {
    inner: PidfdMonitor,
}

#[allow(dead_code)]
impl AsyncPidfdMonitor {
    /// Create a new async pidfd monitor
    pub fn new() -> Self {
        Self {
            inner: PidfdMonitor::new(),
        }
    }

    /// Add a process for monitoring
    pub fn add_process(&mut self, pidfd: RawFd, command: String) -> Result<(), UserErrValue> {
        self.inner.add_process_with_info(pidfd, command)
    }

    /// Check for deaths asynchronously
    pub async fn monitor_once(&mut self) -> Result<Option<RawFd>, UserErrValue> {
        // Use yield_now to make this non-blocking in async context
        async_runtime::futures::yield_now::yield_now().await;
        self.inner.check_for_deaths()
    }

    /// Run continuous monitoring loop
    pub async fn monitor_loop<F>(&mut self, mut handler: F) -> Result<(), UserErrValue>
    where
        F: FnMut(RawFd) -> Result<(), UserErrValue>,
    {
        loop {
            if let Some(dead_pidfd) = self.monitor_once().await? {
                handler(dead_pidfd)?;
            }

            // Small delay to avoid tight loop
            async_runtime::futures::sleep::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Get process count
    pub fn process_count(&self) -> usize {
        self.inner.process_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pidfd_monitor_creation() {
        let monitor = PidfdMonitor::new();
        assert_eq!(monitor.process_count(), 0);
        assert!(monitor.is_enabled());
    }

    #[test]
    fn test_monitor_enable_disable() {
        let mut monitor = PidfdMonitor::new();

        assert!(monitor.is_enabled());

        monitor.set_enabled(false);
        assert!(!monitor.is_enabled());

        monitor.set_enabled(true);
        assert!(monitor.is_enabled());
    }

    #[test]
    fn test_async_monitor_creation() {
        let monitor = AsyncPidfdMonitor::new();
        assert_eq!(monitor.process_count(), 0);
    }

    // Note: Real pidfd tests would require actual process spawning
    // and are better suited for integration tests
}