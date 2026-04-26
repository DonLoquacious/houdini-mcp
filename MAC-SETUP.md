# Mac setup — mcp-houdini (our `don/fixes` fork)

**Audience**: Shane / workshop collaborators on macOS Apple Silicon.
Upstream [`capoomgit/houdini-mcp`](https://github.com/capoomgit/houdini-mcp)
ships a Windows-centric `README.md` with `C:/Users/...` paths throughout;
this doc is the macOS-native companion. Both live side-by-side — read
this for Mac; read `README.md` for the architectural overview.

**Updated**: 2026-04-25 — added env-var port configuration
(`MCP_HOUDINI_PORT`) on both ends so multiple Houdini instances can
run on different ports under the workshop-mcp bucket model. All 12
tools renamed with `houdini_*` prefix per workshop convention. See
"What changed on 2026-04-25" at the bottom and the fork-changes
table for details.

## Prerequisites

- **Houdini 21 on Apple Silicon** (M1/M2/M3/M4). Intel Macs deprecated
  in H21. macOS 11+.
- **uv** — `brew install uv` or see https://github.com/astral-sh/uv.
- **Claude Code** (stdio MCP client). We don't use Claude Desktop.

## Fork-specific changes vs upstream

Delta between `don/fixes` and `origin/main`:

1. **Port configuration via env vars** — both `server.py` (in-Houdini TCP
   listener) and `houdini_mcp_server.py` (bridge-side TCP client) read
   `MCP_HOUDINI_HOST` and `MCP_HOUDINI_PORT` env vars at startup, defaulting
   to `localhost:9877`. This is what enables running multiple Houdini
   instances on one Mac — each launched with a different `MCP_HOUDINI_PORT`
   in its environment. workshop-mcp's bucket-routed setup uses 9877 for the
   internal bucket and 9887 for the external bucket. Default of 9877 (not
   9876) was chosen to leave 9876 free for `com.shane.blender-mcp`.
2. **Cross-platform venv site-packages lookup** in
   `houdini_mcp_server.py` — upstream's path was Windows-only
   (`.venv/Lib/site-packages`). Now resolves both Windows (`Lib`) and
   Unix (`.venv/lib/python*/site-packages`) via `glob`.
3. **`pyproject.toml` runtime deps** — upstream declared only
   `mcp[cli]>=1.4.1`. The bridge script imports `requests` and
   `python-dotenv` unconditionally at module load. Added both to
   `[project].dependencies` so `uv sync` resolves them. Without this
   fix, `uv run python houdini_mcp_server.py` dies with
   `ModuleNotFoundError: No module named 'requests'`.
4. **PySide6/PySide2 conditional import** in `server.py` — upstream
   did `from PySide2 import QtWidgets, QtCore` unconditionally.
   Houdini 21 on Apple Silicon ships PySide6 only (Qt6) — no PySide2
   present. Our fork tries PySide6 first, falls back to PySide2 for
   older Houdinis. The `QtCore.QTimer` API used by the server is
   stable across both.
5. **All 12 tool functions prefixed with `houdini_`** —
   `get_scene_info` → `houdini_get_scene_info`, `create_node` →
   `houdini_create_node`, `execute_houdini_code` → `houdini_execute_code`
   (drops redundant inner `houdini_`), `render_*` → `houdini_render_*`,
   all 6 `opus_*` → `houdini_opus_*`. Bridge-protocol commands
   (`conn.send_command("get_scene_info")` etc.) intentionally untouched
   — those are wire messages to the in-Houdini bridge, not MCP tool
   names. Workshop-wide convention: every MCP server we run namespaces
   its own tools at the server level, so the workshop-mcp aggregator
   stays a clean prefix-routed passthrough.
6. **`MAC-SETUP.md`** — this file.

## Install pattern — symlink, not copy

Editable-addon pattern, same as
[`mcp-blender`](../mcp-blender/): the repo lives at
`~/repos/mcp-houdini/`, and we symlink it into Houdini's user scripts
directory so edits to `server.py` / `__init__.py` go live on the next
Houdini restart (or next manual `import houdinimcp`).

```sh
# Repo is already cloned to ~/repos/mcp-houdini on branch don/fixes.
mkdir -p ~/Library/Preferences/houdini/21.0/scripts/python
ln -s ~/repos/mcp-houdini \
      ~/Library/Preferences/houdini/21.0/scripts/python/houdinimcp
```

Verify:

```sh
ls -la ~/Library/Preferences/houdini/21.0/scripts/python/houdinimcp
# lrwxr-xr-x ... houdinimcp -> /Users/shane/repos/mcp-houdini
```

**That's all the plumbing `import houdinimcp` needs.** Houdini's
default `HOUDINI_PATH` includes `~/Library/Preferences/houdini/21.0`,
which puts `scripts/python/` on `sys.path`, which makes `houdinimcp`
(the symlinked directory) importable.

**No Houdini package JSON is required or wanted.** The package JSON
system adds directories to `HOUDINI_PATH` for Houdini's own
subdirectory scanning (`toolbar/`, `otls/`, etc.); it does **not**
auto-import Python modules, and its `env` section on Mac mis-handles
the `;` separator that upstream's README suggests — which injects
literal semicolons into `HOUDINI_PATH` entries. Skip it.

## Autoload via `456.py` startup hook

Houdini's actual autoload mechanism for Python is the
`pythonrc.py` / `123.py` / `456.py` startup-hook files, picked up from
`HOUDINI_PATH/scripts/`. We use `456.py` — it runs after each scene
load (including the empty default scene at Houdini startup), by which
time Qt's event loop is up so `QtCore.QTimer` callbacks fire
correctly.

Create `~/Library/Preferences/houdini/21.0/scripts/456.py`:

```python
# 456.py — auto-imports houdinimcp when Houdini's UI is ready.
# Idempotent across scene loads via hou.session.houdinimcp_server guard
# inside the plugin.

try:
    import houdinimcp  # noqa: F401 — import side-effect starts TCP server
except Exception as exc:
    import sys, traceback
    print(
        "houdinimcp autoload failed at 456.py: {}: {}".format(
            type(exc).__name__, exc
        ),
        file=sys.stderr,
    )
    traceback.print_exc(file=sys.stderr)
```

With this in place, every Houdini GUI launch fires
`import houdinimcp` after the UI is ready, which runs
`initialize_plugin()` → `start_server()` → TCP listener on
`127.0.0.1:9877`.

### Why `456.py` and not `pythonrc.py`

`pythonrc.py` runs before the UI. The plugin's server uses
`QtCore.QTimer` to poll the socket on the main thread; the timer
needs the Qt event loop to fire. Before-UI is too early.
`456.py` runs after the default scene loads and the UI is fully up.

The plugin's `hou.session.houdinimcp_server` session guard makes
re-invocations at File→New / File→Open idempotent — the first
`import` binds the socket, subsequent imports see the existing
server object and no-op.

### Why not a shelf tool

Upstream's README suggests a shelf tool for manual start/stop.
That still works (the user can click to toggle), but it requires
a click per session. `456.py` removes that step. You can still
add a shelf tool on top of 456.py if you want a visible on/off
switch.

## uv setup for the bridge

```sh
cd ~/repos/mcp-houdini
uv sync
uv run python -c "import mcp.server.fastmcp; print('ok')"
```

With the `don/fixes` `pyproject.toml`, `uv sync` resolves ~30
packages including `mcp[cli]`, `requests`, `python-dotenv`, and
their transitives.

## Claude Code `.mcp.json`

Wire the bridge into a Claude Code session (in `houdini-kb`,
`workshop`, or `blender-kb`) by adding to that repo's `.mcp.json`
**at the repo root** (NOT inside `.claude/` — that path is silently
ignored by Claude Code):

```json
{
  "mcpServers": {
    "houdini": {
      "command": "uv",
      "args": [
        "run",
        "--project",
        "/Users/shane/repos/mcp-houdini",
        "python",
        "/Users/shane/repos/mcp-houdini/houdini_mcp_server.py"
      ]
    }
  }
}
```

Restart the Claude Code session after editing `mcp.json`.

## Verifying end-to-end

1. Restart Houdini (or launch for the first time).
2. Confirm the in-Houdini server is listening: from a regular
   terminal, run `lsof -nP -iTCP:9877 -sTCP:LISTEN`. You should see
   the Houdini process listed with `TCP 127.0.0.1:9877 (LISTEN)`.
3. If you want to see the startup print output directly, open
   **Windows → Python Shell** inside Houdini. (Note: Python Shell
   shows interactive I/O; Python Source Editor is for inputting new
   commands and does not show past stdout.)
4. From Claude Code, call a `houdini` MCP tool (e.g.,
   `houdini_get_scene_info`). First call opens the stdio bridge →
   TCP to 9877; subsequent calls reuse the connection.

### Manual stdio testing — keep stdin open

If you're smoke-testing the bridge by piping JSON-RPC messages from
the shell (`echo ... | uv run python houdini_mcp_server.py`),
**hold stdin open after the last message** or you'll get partial
responses. The bridge processes tool calls async — it dispatches
the JSON-RPC, opens the TCP connection to Houdini, awaits the
response, then writes the result. If stdin EOFs in the middle,
the MCP framework shuts the server down before the async call
returns, and the response never makes it to stdout.

Two patterns that work:

```sh
# Pattern 1: trailing sleep keeps the pipe open while the call
# completes
(
  echo '...init...'
  echo '...notifications/initialized...'
  echo '...tools/call...'
  sleep 8
) | uv run --project ~/repos/mcp-houdini python ~/repos/mcp-houdini/houdini_mcp_server.py
```

```sh
# Pattern 2: pipe through tail to hold stdin
(
  echo '...init...'
  echo '...notifications/initialized...'
  echo '...tools/call...'
  tail -f /dev/null  # never exits; cleanup with kill or Ctrl-C
) | uv run python houdini_mcp_server.py
```

Real MCP clients (Claude Code, etc.) keep stdin open for the
session's lifetime so they never trip this. Only ad-hoc shell
tests do.

## Known issues

- **PySide version**: resolved on `don/fixes` via conditional import
  (see fork-change #4). If a future Houdini changes bindings again,
  the try/except will localize the fix.
- **Benign OPUS warnings**: the bridge prints
  `Warning: Langchain not found...` and an `Error: RAPIDAPI_...` line
  at startup. Both come from the optional OPUS RapidAPI integration
  and do not prevent the bridge from functioning. A future
  `don/fixes` entry can gate the OPUS block behind an env var or
  import-check to silence the noise.
- **Auto-start aggressiveness**: `__init__.py` calls
  `initialize_plugin()` at module load. With `456.py` autoload this
  is what we want; manual `import houdinimcp` elsewhere will trigger
  the same start, which then logs `Failed to start server: [Errno
  48] Address already in use` if the server is already up. The
  plugin's session guard handles the in-Houdini case cleanly
  (no duplicate bind); the hython/bridge-side case just prints a
  harmless error. Not worth fixing upstream right now.

## launchd (the deployment shape we're moving toward)

mcp-blender uses a launchd plist (`com.shane.blender-mcp.plist`) to
keep a foreground Blender alive at login. We're applying the same
pattern to Houdini for the workshop-mcp bucket model:

- `com.shane.houdini-mcp` — internal bucket, env `MCP_HOUDINI_PORT=9877`.
- `com.shane.houdini-mcp.ext` — external bucket, env
  `MCP_HOUDINI_PORT=9887`.

Both plists invoke the Houdini app binary directly so the bridge
plugin auto-loads via `456.py` and binds the port from its
environment.

Empirical: at least 2 simultaneous Houdini Indie instances run fine
on one Mac (verified 2026-04-25). The license check doesn't object.
A 3rd may also work (per `compare/` page mentioning "3 Indie licenses
per facility" — different concept but anecdotally tied), untested.

Plists deploy from `~/repos/workshop/scripts/launchd/` once written.
KeepAlive is set to respawn-on-crash but not respawn-on-clean-exit,
matching the Blender plist's middle ground. workshop-mcp's on-demand
launch logic provides the safety net for clean-exit cases.

## Tool surface (post-rename)

12 tools as of branch `don/fixes`. All names below reflect the
post-rename `houdini_*` namespace; upstream `main` still ships the
unprefixed names.

- **Core**: `houdini_get_scene_info`, `houdini_create_node`,
  `houdini_execute_code`
- **Render**: `houdini_render_single_view`, `houdini_render_quad_views`,
  `houdini_render_specific_camera`
- **OPUS (optional, RapidAPI key required)**: `houdini_opus_get_model_names`,
  `houdini_opus_get_model_params_schema`, `houdini_opus_create_model`,
  `houdini_opus_variate_model`, `houdini_opus_check_job_status`,
  `houdini_opus_import_model_url`

`houdini_execute_code` is the generic Python-eval escape hatch — any
Houdini capability is reachable through it at the cost of not being
typed.

## Upstream issue policy

Same as mcp-blender: **PSAs only, no PRs**. See
`~/repos/workshop/docs/tech-radar.md` → Hold → "Offering PRs to
upstream."

## What changed on 2026-04-24

This doc's install + autoload sections were rewritten after first-run
verification revealed that the original version (written from
upstream's README + surface research) had two factual errors:

1. **Package JSON was claimed to autoload Python modules.** It does
   not. Houdini's package JSON system affects `HOUDINI_PATH` for
   resource discovery (HDAs, toolbars, etc.). It does not auto-import
   modules. Autoload is via `pythonrc.py` / `123.py` / `456.py`.
2. **The package JSON's `env` `PYTHONPATH` value used `;` as a
   separator.** That got interpreted as a literal character on Mac
   and corrupted a HOUDINI_PATH entry (produced
   `/Users/shane/repos/mcp-houdini/;/Users/shane/Library/Preferences/houdini/21.0/scripts/python`
   as a single entry). The symlink alone — without any package JSON
   — puts the module on `sys.path` via Houdini's default HOUDINI_PATH
   behavior.

The current version documents the actually-working setup: symlink +
`456.py`. No package JSON.
