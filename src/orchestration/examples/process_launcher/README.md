# Process Launcher Example

This example demonstrates how to use the `inc_orchestrator` framework to launch and manage external processes in an orchestrated, event-driven manner.

### Overview

This example showcases key orchestration patterns commonly used in automotive and embedded systems where deterministic process management is critical.

### What It Demonstrates

- **CLI Argument Parsing**: Parse command-line arguments to specify which external process to execute
- **Event-Driven Orchestration**: Use timer-based events to control execution flow
- **Process Lifecycle Management**: Launch, monitor, and handle external process execution
- **Sequential and Concurrent Patterns**: Demonstrate both sequential workflows and concurrent execution
- **Error Handling**: Proper error propagation using framework-native error types
- **Resource Management**: Graceful shutdown and cleanup of orchestrated components

### Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   CLI Args      │───▶│  ProcessConfig   │───▶│ ProcessManager  │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                                         │
┌─────────────────┐    ┌──────────────────┐             │
│   Design API    │───▶│   Orchestration  │◀────────────┘
└─────────────────┘    └──────────────────┘
                                │
                       ┌────────▼────────┐
                       │  Async Runtime  │
                       │  - 2 Workers    │
                       │  - Event Loop   │
                       └─────────────────┘
```

### Framework Concepts Demonstrated

1. **Design Pattern**:
   - Creating a `Design` with registered actions and events
   - Registering invoke methods on shared objects (`Arc<Mutex<T>>`)
   - Defining program workflows using `SequenceBuilder` and `ConcurrencyBuilder`

2. **Deployment Configuration**:
   - Binding events to timers for automatic triggering
   - Configuring shutdown events for graceful termination
   - Managing program lifecycle through the orchestration API

3. **Async Runtime Integration**:
   - Using the framework's custom async runtime
   - Configuring execution engines with worker threads
   - Running orchestrated programs with `runtime.block_on()`

4. **Error Management**:
   - Using `UserErrValue` for user-defined errors
   - Proper error propagation through the orchestration chain
   - Handling both system and application-level errors

### Usage

#### Basic Syntax

```bash
cargo run --example process_launcher -- <command> [args...]
```

#### Examples

**Simple Commands:**
```bash
# Print a message
cargo run --example process_launcher -- echo "Hello from inc_orchestrator!"

# Show current date and time
cargo run --example process_launcher -- date

# List current directory contents
cargo run --example process_launcher -- ls -la

# Display system information
cargo run --example process_launcher -- uname -a
```

**Commands with Multiple Arguments:**
```bash
# Create and list a temporary file
cargo run --example process_launcher -- touch /tmp/test_file

# Use find command
cargo run --example process_launcher -- find /usr/bin -name "python*"

# Run with complex arguments
cargo run --example process_launcher -- grep -r "TODO" /tmp
```

**Long-Running Processes:**
```bash
# Sleep for 3 seconds (demonstrates process monitoring)
cargo run --example process_launcher -- sleep 3

# Ping a host (will run until timer triggers cleanup)
cargo run --example process_launcher -- ping -c 3 localhost
```

#### Error Scenarios

The example also demonstrates error handling:

```bash
# Command that doesn't exist
cargo run --example process_launcher -- nonexistent_command

# Command that fails
cargo run --example process_launcher -- ls /nonexistent_directory

# Invalid arguments
cargo run --example process_launcher -- grep
```

### Output Explanation

When you run the example, you'll see structured logging output that shows:

1. **Initialization**: Framework setup and configuration
2. **Process Info**: Details about the command being executed
3. **Event Triggers**: Timer-based events firing (`start_process`, `cleanup`)
4. **Process Execution**: Launching and monitoring the external process
5. **Results**: Process completion status and exit codes
6. **Shutdown**: Graceful cleanup and resource deallocation

Example output:
```
Process Launcher - Orchestrating: echo ["Hello from inc_orchestrator!"]
INFO  Starting process launcher program...
INFO  Process info: echo [with args]
INFO  Launching process #1: echo with args: [args]
Hello from inc_orchestrator!
INFO  Process #1 completed successfully
INFO  Process launcher program finished with result: Ok(())
INFO  Shutting down orchestration...
INFO  Process launcher finished.
```

### Configuration

The example uses several configurable parameters:

- **Timer Intervals**:
  - `start_process` event: 100ms (quick startup)
  - `cleanup` event: 2000ms (2-second execution window)

- **Runtime Configuration**:
  - 2 async worker threads
  - 256-entry task queue
  - Execution engine for concurrent processing

- **Logging Level**: INFO level with full tracing enabled

### Technical Details

#### Process Management

The `ProcessManager` struct handles:
- **Command Execution**: Uses `std::process::Command` for launching processes
- **Output Handling**: Inherits stdout/stderr for real-time output display
- **Error Codes**: Captures and reports process exit codes
- **Instance Tracking**: Numbers each process execution for debugging

#### Event System

The orchestration uses timer-based events:
- **Start Event**: Triggers process execution after 100ms
- **Cleanup Event**: Provides a 2-second execution window
- **Shutdown Event**: Enables graceful termination

#### Thread Safety

All shared state uses `Arc<Mutex<T>>` patterns:
- Process manager is shared between orchestration actions
- Framework ensures thread-safe access to shared resources
- Async runtime manages concurrent execution safely

### Extension Points

This example can be extended to demonstrate:

1. **Inter-Process Communication**: Add iceoryx2 IPC between processes
2. **Process Monitoring**: Health checks and restart logic
3. **Resource Limits**: CPU, memory, and time constraints
4. **Signal Handling**: Graceful process termination
5. **Process Chaining**: Output from one process as input to another
6. **Configuration Files**: External configuration for process parameters

### Troubleshooting

**Common Issues:**

1. **"Usage: process_launcher <command> [args...]"**
   - You need to provide at least one argument (the command to run)
   - Example: `cargo run --example process_launcher -- echo hello`

2. **"Failed to execute process"**
   - The specified command doesn't exist or isn't in PATH
   - Check that the command works when run directly in your shell

3. **Long compilation time**
   - The first build includes many dependencies (iceoryx2, tracing, etc.)
   - Subsequent builds will be much faster

4. **Process runs but output seems cut off**
   - The cleanup timer (2 seconds) might terminate long-running processes
   - This is by design to demonstrate timer-based orchestration

### Related Examples

For other orchestration examples, see the parent `examples/` directory:
- `basic.rs`: Fundamental orchestration patterns
- `shutdown.rs`: Advanced shutdown handling
- `branching.rs`: Conditional execution flows
- `catch_error.rs`: Error handling and recovery patterns

For more information about the `inc_orchestrator` framework, see the main project [README.md](../../../../README.md).