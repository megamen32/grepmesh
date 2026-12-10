# GrepMesh bugs

## server-44 activity guard fails with ENOSPC

On 2026-12-01, the running GrepMesh local index worker logged
`persist index activity guard; deferring extraction for this event batch`
with `No space left on device` under `~/.cache/grepmesh`. Check
`df -h /home/roomhacker` and the `grepmesh-mcp.service` journal on server-44.
The root filesystem reported zero available space. MCP status showed an
active local index alongside the remote index store.
