# nucage

nucage is a small sandbox for Nushell code. It runs Nushell inside a Rust
program. The agent writes one script. The script calls many tools. nucage
returns only the last value as JSON.

The program does not start a `nu` process. It uses the Nushell engine directly.
The engine has no file commands, no process commands and no network commands.
An agent cannot read files, write files or start programs.

## What it does

- It loads tool definitions from a JSON catalog.
- It adds each tool to Nushell as a normal command with flags.
- It runs the agent script in a new stack for each call.
- It blocks external commands such as `^ls`.
- It stops a script after 10 seconds.
- It cuts the output at 32 KiB.
- It sends only the final value to the agent.

## Build

Use Rust 1.90 or newer.

```bash
cargo build --release
```

## Run a script

Write a Nushell pipeline and pass it to `exec`.

```bash
cargo run --release -- exec --script \
  'github list-prs --repo acme/api --state open | where draft == false | first 5'
```

You can also read the script from a file.

```bash
cargo run --release -- exec --file my-script.nu
```

If you do not use `--script` or `--file`, `exec` reads the script from stdin.

## Look at the tools

List all tools:

```bash
cargo run --release -- tools
```

Search for a tool by word:

```bash
cargo run --release -- tools pr
```

The command prints the tool name, the flags and an example.

## Use as an MCP server

`nucage` speaks MCP over stdio.

```bash
nucage mcp --mode direct
```

`direct` exposes all tools as normal MCP tools. Use `--mode nu` to expose only
`search_tools` and `execute_nu`.

Add the server to your MCP client. The client starts `nucage` and talks to it
over stdin and stdout.

## Use a real MCP server

`nucage` can connect to real upstream MCP servers over stdio. Put the servers in
a JSON file.

```json
{
  "servers": {
    "everything": {
      "type": "stdio",
      "command": ["npx", "-y", "@modelcontextprotocol/server-everything"]
    }
  }
}
```

Load the real tools:

```bash
cargo run --release -- tools --upstreams examples/upstreams.json
```

Call a real tool from Nushell:

```bash
cargo run --release -- exec --upstreams examples/upstreams.json \
  --script 'everything echo --message "hello"'
```

Or serve the real tools to an agent:

```bash
cargo run --release -- mcp --mode nu --upstreams examples/upstreams.json
```

`nucage` reads each upstream `tools/list` schema. It adds each tool as a typed
Nushell command with the server name as the namespace. For example,
`everything echo` maps to the upstream `echo` tool.

## Sandbox rules

The sandbox has these rules:

- It uses the default Nushell language commands.
- It adds a short list of safe data commands, for example `where`, `select`,
  `sort-by`, `first`, `get`, `length` and `group-by`.
- It adds only the tools from the catalog.
- It rejects external commands with `^`.
- It rejects file commands such as `source`, `use`, `open`, `save` and `cd`.
- It uses a new stack for each script.
- It uses a 10 second timeout.
- It limits the output to 32 KiB.

## Limits

This is the first version. It has these limits:

- The timeout stops waiting. It does not stop the Nushell thread.
- The check for file commands is simple. The main protection is the command
  allowlist and the check for `^` commands.

## Files

```
src/data.rs      tool catalog and data
src/sandbox.rs   Nushell engine and sandbox rules
src/value.rs     JSON and Nushell value conversion
src/main.rs      command line interface
```
