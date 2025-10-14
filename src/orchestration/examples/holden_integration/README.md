# Holden Integration Example

This example demonstrates how to integrate the `inc_orchestrator` framework with the **Holden process orchestration agent** for advanced containerized process management.

## Overview

This integration combines the high-level orchestration patterns of `inc_orchestrator` with the robust low-level process management capabilities of Holden, enabling:

- **Container-native process spawning** via Holden agent
- **pidfd-based process monitoring** for race-free process management
- **Automatic process restart** on death detection
- **Stateless agent architecture** with caller-managed processes
- **Integration with async runtime** and event-driven orchestration

## Zero-Modification Integration

**Important:** This example demonstrates a key architectural principle of `inc_orchestrator` - **external system integration without modifying the core framework**.

### Why No Core Changes Were Needed

The Holden integration requires **zero modifications** to the `inc_orchestrator` framework itself because:

1. **Extensible Design API**: The framework's `Design` API allows registering custom actions, methods, and event handlers without touching core code
2. **Pluggable Process Managers**: Custom process managers (like `HoldenProcessManager`) can implement any spawning/monitoring strategy
3. **External Communication**: Integration with external agents (Unix sockets, IPC, etc.) happens entirely in user code
4. **Framework Agnostic**: The orchestration patterns work with any underlying process management system

### Integration Through Framework APIs

This example shows how to:

```rust
// Register custom actions using the existing Design API
design.register_invoke_method_async("holden_spawn_0".into(), manager, |mgr| async move {
    // Custom spawning logic via external Holden agent
    mgr.spawn_process(command, args)
});

// Use standard orchestration patterns
design.add_program("HoldenIntegrationProgram", |design_instance, builder| {
    // Standard sequence building with custom actions
    SequenceBuilder::new()
        .with_step(Invoke::from_design("holden_connectivity_test", design_instance))
        .with_step(Invoke::from_design("holden_spawn_0", design_instance))
});
```

### Architectural Benefits

- **Modularity**: Holden integration is self-contained in this example directory
- **Maintainability**: Core framework remains unchanged and stable
- **Flexibility**: Any external system can be integrated using the same patterns
- **Testing**: Integration can be developed and tested independently
- **Deployment**: Framework updates don't affect custom integrations

This demonstrates that `inc_orchestrator` acts as a **coordination framework** rather than a monolithic system, allowing users to bring their own process management, IPC, monitoring, or other subsystems while leveraging the framework's orchestration, event handling, and async runtime capabilities.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                inc_orchestrator                             │
│  ┌─────────────────┐    ┌──────────────────────────────────┐ │
│  │   Design API    │───▶│        Orchestration             │ │
│  │ - Holden Actions│    │ - Event-driven workflow          │ │
│  │ - pidfd Monitor │    │ - Sequential/Concurrent patterns │ │
│  └─────────────────┘    └──────────────────────────────────┘ │
│           │                             │                    │
│           ▼                             ▼                    │
│  ┌─────────────────┐    ┌──────────────────────────────────┐ │
│  │ Holden Client   │───▶│      Async Runtime               │ │
│  │ - Unix sockets  │    │ - pidfd monitoring               │ │
│  │ - FD passing    │    │ - Process restart logic          │ │
│  └─────────────────┘    └──────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
           │
           ▼ Unix Socket + File Descriptor Passing
┌─────────────────────────────────────────────────────────────┐
│                    Holden Agent                             │
│                 (Container/System)                          │
│  - Stateless process spawning                               │
│  - pidfd generation                                         │
│  - Container context inheritance                            │
└─────────────────────────────────────────────────────────────┘
```

## Prerequisites

### 1. Build and Start Holden Agent

First, you need to build and run the Holden agent:

```bash
# Navigate to holden directory (assuming it's a sibling to inc_orchestrator)
cd ../holden

# Build Holden components
make all

# Start the agent (default socket: /tmp/process_orchestrator.sock)
./bin/agent
```

The agent will output:
```
Agent listening on /tmp/process_orchestrator.sock
```

### 2. Build inc_orchestrator with Holden Integration

```bash
# In the inc_orchestrator directory
cargo build --example holden_integration
```

## Usage

### Complete Syntax

```bash
cargo run --example holden_integration -- [--qm|--direct] [--once|--loop] <command1> [<command2>] ...
```

**Execution Modes:**
- `--qm`: Execute processes via Holden agent in containers
- `--direct`: Execute processes directly on host [default]

**Execution Behaviors:**
- `--once`: Run processes once and exit [default]
- `--loop`: Continuously monitor and restart processes

### Container Mode Examples (--qm)

**Container One-Shot Execution:**
```bash
# Run command once via Holden agent and exit
cargo run --example holden_integration -- --qm --once "sleep 3"

# With custom socket path
HOLDEN_SOCKET_PATH=/run/holden/qm_orchestrator.sock \
  cargo run --example holden_integration -- --qm --once "date"
```

**Container Continuous Monitoring:**
```bash
# Continuously monitor and restart processes via Holden agent
cargo run --example holden_integration -- --qm --loop "ping localhost"
```

### Direct Mode Examples (--direct)

**Direct One-Shot Execution:**
```bash
# Run command once directly on host and exit
cargo run --example holden_integration -- --direct --once "echo Hello"
cargo run --example holden_integration -- --once "date"  # --direct is default
```

**Direct Continuous Monitoring:**
```bash
# Continuously monitor and restart processes on host
cargo run --example holden_integration -- --direct --loop "sleep 5"
```

### Multiple Process Examples

```bash
# Multiple processes in container mode, one-shot
cargo run --example holden_integration -- --qm --once "echo Hello" "sleep 2" "date"

# Multiple processes in direct mode, continuous
cargo run --example holden_integration -- --direct --loop "echo Step1" "sleep 1" "echo Step2"
```

## Features Demonstrated

### 1. **Process Spawning via Holden Agent**

The example demonstrates how `inc_orchestrator` can spawn processes through the Holden agent instead of using standard `std::process::Command`. This provides:

- **Container namespace inheritance**: Processes inherit the agent's container context
- **Stateless operation**: No agent-side process tracking
- **pidfd-based references**: Linux pidfd file descriptors for robust process management

### 2. **pidfd-based Monitoring**

Using Linux's `pidfd` feature for process monitoring provides:

- **Race-free process management**: No PID reuse issues
- **Efficient death detection**: Uses `poll()` system call
- **Direct process control**: Operations directly on process file descriptors

### 3. **Orchestration Integration**

The example shows how to:

- **Register Holden-based actions** in orchestration designs
- **Create event-driven workflows** with Holden processes
- **Implement monitoring loops** using async runtime
- **Handle process restart logic** automatically

### 4. **Process Resource Management**

The integration includes comprehensive process lifecycle management:

- **Automatic cleanup**: Finished processes are detected and removed from tracking
- **Memory leak prevention**: Prevents accumulation of dead process references
- **Resource monitoring**: Uses `kill -0` syscalls to detect process termination
- **Zombie prevention**: Proper process cleanup in both container and direct modes

### 5. **Advanced Patterns**

- **Sequential execution**: Initialize → Test → Spawn → Monitor → Cleanup
- **Concurrent monitoring**: Multiple processes monitored simultaneously
- **Event-driven flow**: Timer-based orchestration progression
- **Error handling**: Robust error propagation and recovery

## Configuration

### Execution Modes

The integration supports two execution modes:

1. **Container Mode (`--qm`)**:
   - Processes are spawned via Holden agent in containers
   - Requires a running Holden agent
   - Uses Unix domain socket communication
   - Processes inherit the agent's container context
   - Supports pidfd-based monitoring

2. **Direct Mode (`--direct`)** [default]:
   - Processes are spawned directly on the host
   - Uses standard `std::process::Command`
   - No external agent required
   - Simpler setup for testing

### Execution Behaviors

The integration supports two execution behaviors:

1. **One-Shot (`--once`)** [default]:
   - Run all specified processes once and exit
   - No monitoring or restart logic
   - Suitable for batch operations or simple task execution

2. **Continuous (`--loop`)**:
   - Continuously monitor and restart processes
   - Uses timer-based event triggering
   - Implements process death detection and restart logic
   - Suitable for long-running services

### Environment Variables

- `HOLDEN_SOCKET_PATH`: Path to Holden agent socket (default: `/tmp/process_orchestrator.sock`)
  - Only used in container mode (`--qm`)
  - Allows connecting to agents on custom socket paths
  - Essential for qm/container environments with non-standard socket locations

### Socket Configuration Examples

```bash
# Use default socket path
cargo run --example holden_integration -- --qm --once "echo test"

# Use custom socket path for qm/container environments
HOLDEN_SOCKET_PATH=/run/holden/qm_orchestrator.sock \
  cargo run --example holden_integration -- --qm --once "date"

# Direct mode ignores socket configuration
HOLDEN_SOCKET_PATH=/ignored/path \
  cargo run --example holden_integration -- --direct --once "echo test"
```

## Expected Output

### Container Mode (--qm --once)

```bash
HOLDEN_SOCKET_PATH=/run/holden/qm_orchestrator.sock \
  cargo run --example holden_integration -- --qm --once "sleep 3"
```

**Expected output:**
```
Process Orchestration Example
=============================
Execution mode: Container (via Holden agent)
Socket path: /run/holden/qm_orchestrator.sock
Execution behavior: One-shot (run once and exit)
Commands to orchestrate:
  1: sleep ["3"]

2025-10-15T13:04:51.429307Z ERROR ThreadId(03) tracing_perfetto_sdk_layer::native_layer: background trace poll operation failed; will terminate error=FlushFailed
2025-10-15T13:04:51.431912Z  INFO ThreadId(01) holden_integration: Starting container (Holden) orchestration...
2025-10-15T13:04:51.432102Z  INFO ThreadId(05) holden_integration: Testing Holden agent connectivity...
2025-10-15T13:04:51.432261Z  INFO ThreadId(05) holden_integration: ✓ Holden agent is reachable and responsive
2025-10-15T13:04:51.432295Z  INFO ThreadId(05) holden_integration: === Holden Process Status ===
2025-10-15T13:04:51.432299Z  INFO ThreadId(05) holden_integration: Active processes: 0
2025-10-15T13:04:51.432304Z  INFO ThreadId(05) holden_integration:   (No active processes)
2025-10-15T13:04:51.432485Z  INFO ThreadId(05) holden_integration: Spawned process via Holden agent: sleep (PID: 308)
2025-10-15T13:04:51.432496Z  INFO ThreadId(05) holden_integration: Successfully spawned 'sleep' via Holden (PID: 308)
2025-10-15T13:04:51.432505Z  INFO ThreadId(05) holden_integration: === Holden Process Status ===
2025-10-15T13:04:51.432509Z  INFO ThreadId(05) holden_integration: Active processes: 1
2025-10-15T13:04:51.432513Z  INFO ThreadId(05) holden_integration:   PID 308: sleep ["3"]
2025-10-15T13:04:51.432521Z  INFO ThreadId(05) holden_integration: OneShot execution completed. Program will exit.
```

### Direct Mode (--direct --once)

```bash
cargo run --example holden_integration -- --direct --once "echo Hello World"
```

**Expected output:**
```
Process Orchestration Example
=============================
Execution mode: Direct (on host)
Execution behavior: One-shot (run once and exit)
Commands to orchestrate:
  1: echo ["Hello", "World"]

INFO  Starting direct orchestration...
INFO  === Direct Process Status ===
INFO  Spawned processes: 0
INFO    (No processes spawned)
INFO  Successfully spawned 'echo' directly (PID: 12345)
Hello World
INFO  === Direct Process Status ===
INFO  Spawned processes: 1
INFO    PID 12345: echo ["Hello", "World"]
INFO  OneShot execution completed. Program will exit.
```

### Key Output Features

1. **Clean Argument Display**: Process arguments are shown as clean arrays like `["arg1", "arg2"]` instead of internal data structures

2. **Execution Mode Reporting**: Clear indication of container vs direct mode and one-shot vs continuous behavior

3. **Process Status Updates**: Regular status reports showing active/spawned processes with clean formatting

4. **Perfetto Tracing Warning**: The `tracing_perfetto_sdk_layer` error is harmless - it indicates the performance tracing system cannot write to its destination (common in container environments). This doesn't affect functionality.

### Periodic Mode Output (--every=N)

In periodic mode with automatic cleanup, you'll see cycles of process spawning, monitoring, and cleanup:

```bash
# Container mode example: cargo run --example holden_integration -- --qm --every=1500 "sleep 3"
INFO  Successfully spawned 'sleep' via Holden (PID: 12345)
INFO  === Holden Process Status ===
INFO  Active processes: 1
INFO    PID 12345: sleep ["3"]
# ... 3 seconds later (process finishes) ...
INFO  Process 'sleep' (PID: 12345) has finished, marking for cleanup
INFO  Cleaned up process 'sleep' (PID: 12345) from tracking
INFO  Cleaned up 1 finished processes from Holden tracking
INFO  === Holden Process Status ===
INFO  Active processes: 0
```

### Restart-on-Death Mode Output (--loop)

In restart-on-death mode, you'll see monitoring cycles:
```
INFO  Process died - restart logic not implemented yet
INFO  === Process Status ===
INFO  Spawned processes: 1
INFO  Successfully restarted 'command' (PID: new_pid)
```

## Technical Implementation Details

### Message Protocol

The integration implements Holden's binary message protocol:

```rust
#[repr(C)]
struct MessageHeader {
    msg_type: u32,
    length: u32,
}
```

### File Descriptor Passing

Uses Unix domain socket control messages (`SCM_RIGHTS`) to receive pidfds:

```rust
let cmsg = unsafe { CMSG_FIRSTHDR(&msg) };
if cmsg_ref.cmsg_level == SOL_SOCKET && cmsg_ref.cmsg_type == SCM_RIGHTS {
    let fd = unsafe { *(CMSG_DATA(cmsg) as *const RawFd) };
}
```

### pidfd System Calls

Direct integration with Linux pidfd syscalls:

```rust
fn pidfd_open(pid: pid_t, flags: u32) -> RawFd {
    unsafe { libc::syscall(libc::SYS_pidfd_open, pid, flags) as RawFd }
}
```

### Async Integration

Bridges blocking pidfd operations with async runtime:

```rust
pub async fn monitor_once(&mut self) -> Result<Option<RawFd>, UserErrValue> {
    async_runtime::futures::yield_now().await;
    self.inner.check_for_deaths()
}
```

### Process Cleanup Logic

Automatic resource management prevents process accumulation:

```rust
// Container mode: Use kill -0 to check process liveness
fn is_process_alive(&self, pid: u32) -> bool {
    Command::new("kill").arg("-0").arg(pid.to_string()).output()
        .map(|output| output.status.success()).unwrap_or(false)
}

// Direct mode: Use Child handles for zombie prevention
match child.try_wait() {
    Ok(Some(exit_status)) => {
        // Process finished, remove from tracking and cleanup
        finished_indices.push(i);
    }
    Ok(None) => {
        // Process still running
    }
}
```

## Troubleshooting

### Common Issues

1. **"Failed to connect to Holden agent"**
   - Ensure Holden agent is running: `./bin/agent`
   - Check socket path matches: default is `/tmp/process_orchestrator.sock`
   - Verify permissions on socket file

2. **"Holden agent ping failed"**
   - Agent may be running but not responding
   - Check agent logs for errors
   - Restart the agent: `pkill agent && ./bin/agent`

3. **"Failed to receive file descriptor"**
   - This indicates a protocol-level issue
   - Ensure Holden agent version is compatible
   - Check for socket communication errors

4. **"Process spawning fails"**
   - Command may not exist in agent's environment
   - Check agent's PATH and container configuration
   - Verify command syntax and arguments

5. **"tracing_perfetto_sdk_layer: background trace poll operation failed; will terminate error=FlushFailed"**
   - This is a **harmless warning** from the Perfetto performance tracing system
   - Indicates tracing cannot write to its destination (common in containers)
   - **Does not affect application functionality** - the orchestration will work normally
   - Can be ignored in container/qm environments

6. **"Process count keeps increasing in periodic mode"**
   - This was a previous issue where finished processes accumulated in tracking
   - **Fixed**: Automatic process cleanup now removes finished processes
   - You should see cleanup messages like "Cleaned up N finished processes"
   - If you still see accumulation, check that processes are actually terminating with `ps aux`

### Debug Information

Enable detailed logging:

```bash
RUST_LOG=debug cargo run --example holden_integration -- "echo test"
```

Check Holden agent status:

```bash
# In holden directory
./bin/orchestrator "echo test" "sleep 1"  # Test agent directly
```

## Integration Benefits

This integration provides several advantages over standard process management:

1. **Container Integration**: Processes automatically inherit container context
2. **Robustness**: pidfd-based monitoring eliminates PID reuse races
3. **Scalability**: Stateless agent design supports high process counts
4. **Separation of Concerns**: Orchestration logic separate from process spawning
5. **Modern Linux Features**: Leverages latest kernel capabilities

## Future Enhancements

Potential improvements to this integration:

1. **Async pidfd monitoring**: Full async/await integration with epoll
2. **Process constraints**: CPU/memory limits via Holden
3. **Networking integration**: Container networking configuration
4. **Security policies**: SELinux/AppArmor integration
5. **Metrics collection**: Process performance monitoring
6. **Cluster support**: Multi-node process orchestration

## Related Documentation

- [Holden README](../../../../holden/README.md) - Holden agent documentation
- [inc_orchestrator Examples](../README.md) - Other orchestration examples
- [Linux pidfd documentation](https://man7.org/linux/man-pages/man2/pidfd_open.2.html)
- [Unix domain sockets](https://man7.org/linux/man-pages/man7/unix.7.html)

For more information about the `inc_orchestrator` framework, see the main project [README.md](../../../../README.md).