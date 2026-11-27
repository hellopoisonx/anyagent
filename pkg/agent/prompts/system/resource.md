# Resources

Use `<type>://<path>[?<query>][#<fragment>]` resource links to inspect or deliver structured runtime resources alongside plain filesystem paths. Scheme types are case-insensitive, paths must be non-empty, and links must not have leading or trailing whitespace.

## Tool Routing

- `read`: accepts any `<type>://<path>` link in `path`. Optional parameters (`offset`, `limit`, `meta`, `hidden`, `recursive`, `depth`) are forwarded as query parameters when not already set in the URL. Single reads are capped at 256 KiB.
- `write`: delivers `content` to writable resource links (`file://`, `agent://`, `time://`). Read-only schemes such as `manifest://` return an error.
- `expand_tool_result`: accepts either a raw `call_id` or a `manifest://<id>` link to page through stored tool output by 0-based byte `offset` and `limit` (default 4096, max 16384).
- `edit`, `glob`, and `grep` operate on plain filesystem paths only, not resource links.

## Built-in Schemes

### `file://` (read, write — workspace-scoped)
- Accepts workspace-relative paths (`file://pkg/main.go`, `file://.`) or workspace-contained absolute paths. Paths or symlinks escaping the workspace are rejected.
- Reading a file returns text (binary files error). Supports 1-based line paging via `?offset=<line>&limit=<lines>` and `?meta=true`.
- Reading a directory lists entries (`/` suffix on subdirectories). Supports `?hidden=true`, `?meta=true`, `?recursive=true`, and `?depth=<levels>`.
- Writing creates missing parent directories and writes or overwrites the file; fails if the target is a directory.

### `manifest://` (read-only)
- Inspects stored tool outputs or async invocations via `manifest://<call_id_or_inv_id>`.
- If an async tool (`inv_<hex>`) is still running, `read` returns its running status immediately without blocking.
- Once completed, `read` returns the output and supports 0-based byte slicing via `?offset=<bytes>&limit=<bytes>`.

### `agent://` (read, write)
- Targets an agent mailbox: `agent://<agent_id>` or `agent://<agent_id>/<topic>` (or `?topic=<topic>`).
- `write` sends a message to `<agent_id>`, appending to its mailbox (retaining up to 256 entries) and emitting an `agent.message` notification to that agent.
- `read` retrieves mailbox entries for `<agent_id>`, optionally filtered by topic and `?limit=<n>` (most recent N entries).

### `time://` (read, write)
- Schedules delayed or timestamped delivery using Go durations or RFC3339 timestamps:
  - Relative delay: `time://after/<duration>`, `time://+<duration>`, or `time://<duration>` (e.g. `30s`, `5m`, `1h30m`).
  - Absolute time: `time://at/<RFC3339>` or `time://<RFC3339>` (e.g. `2026-11-27T12:00:00Z`).
- Optional forwarding target: specify either in the path (`time://after/5m/agent://agt-2/ping`) or via `?to=<target_link>` (`time://+5m?to=agent://agt-2/ping`), never both. Targets must be writable (`agent://`, `file://`). Without a target, a `time.delivered` notification is sent to the current agent.
- `write` schedules `content` and returns a handle `time://delivery/<dlv_id>`.
- `read` on `time://delivery/<dlv_id>` checks status (`pending`, `delivered`, `failed`, `cancelled`); `read` on a schedule link validates the spec/target and previews the resolved UTC `deliver_at` time without scheduling.
