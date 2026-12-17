# ADR 0001: Share the transport, keep file access in GrepMesh

Accepted · 2026-12-17

## Context

The networking extracted from GrepMesh into mesh-core also serves BezHands
(GPTAdmin) and BezHarness (Agent Herder). A machine identity tells us which
peer sent a request. It cannot tell us which files a caller may read. Requiring
an administration server for either discovery or file permissions would break
standalone search.

## Decision

- Use mesh-core for discovery, peer identity and message delivery. Register
  `grepmesh` as a named service. One `meshd` serves the host. The mesh-core
  client reuses it, requests OS activation when absent and reconnects after a
  crash. Concurrent clients must not start competing daemons. Exiting GrepMesh
  must not stop other clients' transport. GrepMesh owns no second mesh registry.
- GrepMesh authenticates its clients and authorizes hosts, operations, paths and
  federated sources. BezHands uses the same `/mcp` endpoint as other clients.
  Never import its roles, profiles or filesystem ACLs. A browser login verifies
  identity only; GrepMesh decides access. Apply the same policy to search,
  browsing, previews, result streams and reading a file returned by search.
- An administrator manages client grants through the `access` MCP tool or
  `POST /api/access`. A grant to read as owner does not grant administration.
  Revocation applies on the next request. The receiving node checks its own
  grant for the authenticated peer and handles the request locally, without
  forwarding it under its own authority.
- Keep permission, indexing and exclusions separate. An owner can explicitly
  search and read any directory accessible to the OS process except excluded
  trees such as build outputs, caches and dynamic pseudo-filesystems. New
  projects do not need registration. Keep persistent indexes and watches narrow;
  use live search outside them. See [operational exclusions](../PHILOSOPHY.md).

## Consequences and acceptance

Local search must survive loss of meshd, a peer, BezHands or BezHarness. Return
unavailable hosts explicitly and recover discovery without restarting GrepMesh.
Direct authenticated routes can coexist while peers migrate. Compute placement
belongs to mesh-core; it does not confer document access.

Verify two nodes without the administration services: search an unindexed
directory, open the matching file, reject an ungranted peer and forged caller
metadata, revoke a client, then disconnect and restore a peer while local reads
continue. These are acceptance criteria, not a claim about a particular rollout.
