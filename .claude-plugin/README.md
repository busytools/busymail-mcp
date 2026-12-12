# Busymail for Claude Code

Connect Claude Code to your Busymail mailbox over MCP. One plugin, one token prompt, no config file
to edit.

## Install

```
/plugin marketplace add busytools/busymail-mcp
/plugin install busymail@busymail
```

On first enable, Claude Code asks for your Busymail MCP token - create one in Busymail under
Settings, under MCP. The token is a sensitive option: it is masked and stored in your system
credential store, not in `settings.json`.

## What it does

The plugin declares the hosted Busymail MCP server at `https://busymail.app/mcp` as a remote HTTP
server. The tools are the Busymail catalog: read and search mail, summaries, archive, pin, and a
`send_email` tool that only queues.

Every message the agent writes waits for you in the approval queue, and approving it needs a
signed-in session in Busymail - so the token that wrote a message cannot approve it.

Setup details and the other clients: https://busymail.app/mcp-setup
