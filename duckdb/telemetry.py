"""Send traces to Sentry when SENTRY_DSN is set; without it every call here is a no-op.

The server's routes sit under the MCP token, so every event is scrubbed of it before it leaves the machine. MCP
requests that call no tool (pings, tools/list) are dropped: clients send them all day and they say nothing about speed.
"""

import json
import os
import resource
import time

import sentry_sdk
from sentry_sdk.integrations.logging import LoggingIntegration

TOKENS = [t for t in (os.environ.get("MCP_TOKEN", ""), *os.environ.get("MCP_TOKEN_PREVIOUS", "").split(",")) if t]
TOOL_OP = "mcp.tool"


def scrub(event, hint):
    if not TOKENS:
        return event
    text = json.dumps(event, default=str)
    for token in TOKENS:
        text = text.replace(token, "<token>")
    return json.loads(text)


def keep_transaction(event, hint):
    name = event.get("transaction") or ""
    if name.endswith("/mcp") and not any(s.get("op") == TOOL_OP for s in event.get("spans") or []):
        return None
    return scrub(event, hint)


def sample(context) -> float:
    scope = context.get("asgi_scope") or {}
    # The health check is CI's and the deploy's; it costs nothing worth timing.
    return 0.0 if scope.get("path") == "/health" else 1.0


def release() -> str | None:
    """The running release: RELEASE (the flake's revision on a NixOS host), else the tag of Fly's image."""
    return os.environ.get("RELEASE") or os.environ.get("FLY_IMAGE_REF", "").rsplit(":", 1)[-1] or None


def init(component: str) -> None:
    sentry_sdk.init(
        dsn=os.environ.get("SENTRY_DSN") or None,
        traces_sampler=sample,
        before_send=scrub,
        before_send_transaction=keep_transaction,
        send_default_pii=False,
        # Sentry Logs for querylog.py's entries only: the logging module's records stay out.
        enable_logs=True,
        integrations=[LoggingIntegration(sentry_logs_level=None)],
        # The release is the deployed image; Fly sets the image ref.
        release=release(),
        server_name=component,
    )
    sentry_sdk.set_tag("component", component)


def boot_time() -> float:
    """When the machine booted, as a Unix time: on Fly a stopped machine starts a fresh VM, so this is the wake."""
    with open("/proc/uptime") as f:
        return time.time() - float(f.read().split()[0])


def process_start() -> float:
    """When this process started, as a Unix time."""
    with open("/proc/self/stat") as f:
        ticks = int(f.read().rsplit(")", 1)[1].split()[19])
    return boot_time() + ticks / os.sysconf("SC_CLK_TCK")


def peak_mb() -> int:
    """The most memory this process has held so far, in MB (ru_maxrss is KB on Linux)."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss >> 10


def reset_peak() -> None:
    """Start the process's peak memory over (Linux only), so peak_since_reset_mb gives one step's own peak."""
    try:
        with open("/proc/self/clear_refs", "w") as f:
            f.write("5")
    except OSError:
        pass


def peak_since_reset_mb() -> int:
    """The most memory this process has held since reset_peak, in MB; peak_mb where /proc is missing."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) >> 10
    except OSError:
        pass
    return peak_mb()
