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

//! Holden Agent Client Implementation
//!
//! This module provides a Rust client for communicating with the Holden
//! process orchestration agent via Unix domain sockets and file descriptor passing.

use foundation::prelude::*;
use std::os::unix::io::RawFd;
use std::os::unix::net::UnixStream;
use std::io::{Read, Write};

/// Maximum process name length (from Holden protocol.h)
const MAX_PROCESS_NAME: usize = 256;
/// Maximum number of arguments (from Holden protocol.h)
const MAX_ARGS: usize = 32;
/// Maximum argument length (from Holden protocol.h)
const MAX_ARG_LEN: usize = 256;
/// Maximum error message length (from Holden protocol.h)
#[allow(dead_code)]
const MAX_ERROR_MSG: usize = 512;

/// Message types from Holden protocol
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq)]
#[allow(dead_code)]
pub enum MessageType {
    StartProcess = 1,
    ProcessStarted = 2,
    ProcessError = 3,
    Ack = 4,
    ListProcesses = 5,
    ProcessList = 6,
    StopProcess = 7,
    ProcessStopped = 8,
    ApplyConstraints = 9,
    ConstraintsApplied = 10,
    Ping = 11,
    Pong = 12,
}

/// Message header structure (matches Holden protocol.h)
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct MessageHeader {
    msg_type: u32,
    length: u32,
}

/// Start process message structure
#[repr(C)]
#[derive(Debug)]
struct StartProcessMsg {
    name: [u8; MAX_PROCESS_NAME],
    args: [[u8; MAX_ARG_LEN]; MAX_ARGS],
    arg_count: i32,
}

/// Process started response structure
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct ProcessStartedMsg {
    host_pid: u32,
    container_pid: u32,
}

/// Process error response structure
#[repr(C)]
#[derive(Debug)]
#[allow(dead_code)]
struct ProcessErrorMsg {
    error: [u8; MAX_ERROR_MSG],
}

/// Complete message structure
#[repr(C)]
#[allow(dead_code)]
union MessageData {
    start_process: std::mem::ManuallyDrop<StartProcessMsg>,
    process_started: std::mem::ManuallyDrop<ProcessStartedMsg>,
    process_error: std::mem::ManuallyDrop<ProcessErrorMsg>,
}

#[repr(C)]
#[allow(dead_code)]
struct Message {
    header: MessageHeader,
    data: MessageData,
}

/// Holden agent client for process spawning
#[derive(Debug)]
pub struct HoldenClient {
    socket_path: String,
}

impl HoldenClient {
    /// Create a new Holden client
    pub fn new(socket_path: &str) -> Result<Self, CommonErrors> {
        Ok(Self {
            socket_path: socket_path.to_string(),
        })
    }

    /// Connect to the Holden agent
    fn connect(&self) -> Result<UnixStream, String> {
        UnixStream::connect(&self.socket_path)
            .map_err(|e| format!("Failed to connect to Holden agent at {}: {}", self.socket_path, e))
    }

    /// Send a message to the agent
    fn send_message(&self, stream: &mut UnixStream, msg_type: MessageType, data: &[u8]) -> Result<(), String> {
        let header = MessageHeader {
            msg_type: msg_type as u32,
            length: data.len() as u32,
        };

        // Send header
        let header_bytes = unsafe {
            std::slice::from_raw_parts(
                &header as *const MessageHeader as *const u8,
                std::mem::size_of::<MessageHeader>()
            )
        };

        stream.write_all(header_bytes)
            .map_err(|e| format!("Failed to send message header: {}", e))?;

        // Send data if any
        if !data.is_empty() {
            stream.write_all(data)
                .map_err(|e| format!("Failed to send message data: {}", e))?;
        }

        Ok(())
    }

    /// Receive a message from the agent
    fn recv_message(&self, stream: &mut UnixStream) -> Result<(MessageType, Vec<u8>), String> {
        // Read header
        let mut header_bytes = [0u8; std::mem::size_of::<MessageHeader>()];
        stream.read_exact(&mut header_bytes)
            .map_err(|e| format!("Failed to read message header: {}", e))?;

        let header = unsafe {
            std::ptr::read(header_bytes.as_ptr() as *const MessageHeader)
        };

        // Convert message type
        let msg_type = match header.msg_type {
            2 => MessageType::ProcessStarted,
            3 => MessageType::ProcessError,
            12 => MessageType::Pong,
            _ => return Err(format!("Unknown message type: {}", header.msg_type)),
        };

        // Read data if any
        let mut data = Vec::new(header.length as usize);
        for _ in 0..header.length {
            data.push(0u8);
        }
        if header.length > 0 {
            let mut temp_buffer = std::vec![0u8; header.length as usize];
            stream.read_exact(&mut temp_buffer)
                .map_err(|e| format!("Failed to read message data: {}", e))?;
            // Copy data from temp buffer to foundation Vec
            data.clear();
            for byte in temp_buffer {
                data.push(byte);
            }
        }

        Ok((msg_type, data))
    }

    /// Receive a file descriptor from the agent
    fn recv_fd(&self, stream: &UnixStream) -> Result<RawFd, String> {
        use std::os::unix::io::AsRawFd;
        use libc::{recvmsg, msghdr, iovec, SOL_SOCKET, SCM_RIGHTS, CMSG_FIRSTHDR, CMSG_DATA};

        let socket_fd = stream.as_raw_fd();
        let mut buf = [0u8; 1];
        let mut control_buf = [0u8; 64]; // Space for control message

        let mut iov = iovec {
            iov_base: buf.as_mut_ptr() as *mut libc::c_void,
            iov_len: buf.len(),
        };

        let mut msg: msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control_buf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = control_buf.len();

        let result = unsafe { recvmsg(socket_fd, &mut msg, 0) };
        if result < 0 {
            return Err("Failed to receive file descriptor".to_string());
        }

        // Extract file descriptor from control message
        let cmsg = unsafe { CMSG_FIRSTHDR(&msg) };
        if cmsg.is_null() {
            return Err("No control message received".to_string());
        }

        let cmsg_ref = unsafe { &*cmsg };
        if cmsg_ref.cmsg_level != SOL_SOCKET || cmsg_ref.cmsg_type != SCM_RIGHTS {
            return Err("Invalid control message type".to_string());
        }

        let fd_ptr = unsafe { CMSG_DATA(cmsg) as *const RawFd };
        let fd = unsafe { *fd_ptr };

        Ok(fd)
    }

    /// Start a process via the Holden agent
    pub fn start_process(&mut self, command: &str, args: &[&str]) -> Result<(u32, RawFd), String> {
        let mut stream = self.connect()?;

        // Prepare start process message
        let mut start_msg = StartProcessMsg {
            name: [0; MAX_PROCESS_NAME],
            args: [[0; MAX_ARG_LEN]; MAX_ARGS],
            arg_count: 0,
        };

        // Copy command name
        let cmd_bytes = command.as_bytes();
        let cmd_len = std::cmp::min(cmd_bytes.len(), MAX_PROCESS_NAME - 1);
        start_msg.name[..cmd_len].copy_from_slice(&cmd_bytes[..cmd_len]);

        // Copy arguments
        for (i, arg) in args.iter().enumerate() {
            if i >= MAX_ARGS {
                break;
            }
            let arg_bytes = arg.as_bytes();
            let arg_len = std::cmp::min(arg_bytes.len(), MAX_ARG_LEN - 1);
            start_msg.args[i][..arg_len].copy_from_slice(&arg_bytes[..arg_len]);
            start_msg.arg_count += 1;
        }

        // Send start process message
        let data_bytes = unsafe {
            std::slice::from_raw_parts(
                &start_msg as *const StartProcessMsg as *const u8,
                std::mem::size_of::<StartProcessMsg>()
            )
        };

        self.send_message(&mut stream, MessageType::StartProcess, data_bytes)?;

        // Receive response
        let (msg_type, data) = self.recv_message(&mut stream)?;

        match msg_type {
            MessageType::ProcessStarted => {
                if data.len() < std::mem::size_of::<ProcessStartedMsg>() {
                    return Err("Invalid ProcessStarted message size".to_string());
                }

                let response = unsafe {
                    std::ptr::read(data.as_ptr() as *const ProcessStartedMsg)
                };

                // Receive the pidfd
                let pidfd = self.recv_fd(&stream)?;

                Ok((response.host_pid, pidfd))
            }
            MessageType::ProcessError => {
                let error_msg = String::from_utf8_lossy(&data);
                Err(format!("Process start failed: {}", error_msg))
            }
            _ => {
                Err(format!("Unexpected response type: {:?}", msg_type))
            }
        }
    }

    /// Ping the agent to check if it's alive
    pub fn ping(&mut self) -> Result<(), String> {
        let mut stream = self.connect()?;

        // Send ping message
        self.send_message(&mut stream, MessageType::Ping, &[])?;

        // Receive pong response
        let (msg_type, _) = self.recv_message(&mut stream)?;

        match msg_type {
            MessageType::Pong => Ok(()),
            _ => Err(format!("Expected Pong, got {:?}", msg_type)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_type_values() {
        assert_eq!(MessageType::StartProcess as u32, 1);
        assert_eq!(MessageType::ProcessStarted as u32, 2);
        assert_eq!(MessageType::ProcessError as u32, 3);
        assert_eq!(MessageType::Ping as u32, 11);
        assert_eq!(MessageType::Pong as u32, 12);
    }

    #[test]
    fn test_holden_client_creation() {
        let client = HoldenClient::new("/tmp/test.sock");
        assert!(client.is_ok());

        let client = client.unwrap();
        assert_eq!(client.socket_path, "/tmp/test.sock");
    }

    #[test]
    fn test_message_header_size() {
        // Ensure our header matches the C structure size
        assert_eq!(std::mem::size_of::<MessageHeader>(), 8);
    }

    #[test]
    fn test_start_process_msg_size() {
        // Verify message structure sizes match expectations
        let expected_size = MAX_PROCESS_NAME + (MAX_ARGS * MAX_ARG_LEN) + 4; // +4 for arg_count
        assert_eq!(std::mem::size_of::<StartProcessMsg>(), expected_size);
    }
}