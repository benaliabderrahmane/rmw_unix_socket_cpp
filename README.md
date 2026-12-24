# rmw_unix_socket_cpp

[![coverage main](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/benaliabderrahmane/rmw_unix_socket_cpp/refs/heads/badges/main/coverage.json&label=coverage%20main)](https://github.com/benaliabderrahmane/rmw_unix_socket_cpp/actions/workflows/coverage.yml?query=branch%3Amain)
[![coverage devel](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/benaliabderrahmane/rmw_unix_socket_cpp/refs/heads/badges/devel/coverage.json&label=coverage%20devel)](https://github.com/benaliabderrahmane/rmw_unix_socket_cpp/actions/workflows/coverage.yml?query=branch%3Adevel)

A lightweight, **localhost-only** RMW (ROS Middleware) implementation for ROS 2,
built on Unix domain sockets and POSIX shared memory instead of DDS.

It targets single-machine deployments with many nodes (150+ in production) and a
small, deterministic resource footprint — no DDS, no daemon, and no background
thread unless your executor asks to be called back. Discovery is a shared-memory
registry; data moves over `AF_UNIX`
datagram sockets; the wait set is `epoll` + `eventfd`.

## When to use it (and when not)

**Use it when:**
- Everything runs on **one Linux host** (bare metal or co-located containers).
- You want lower overhead and more predictable resource usage than DDS.
- You don't need network communication, security, or DDS interoperability.

**Don't use it when:**
- Nodes span **multiple machines** — `AF_UNIX` is local-only. Use CycloneDDS or Zenoh.
- You need DDS interop, content filtering, zero-copy loaned messages, or
  deadline/lifespan/liveliness QoS. See [Limitations](#limitations).

## Status

- ROS 2 **Jazzy**, **Rolling**, and **Lyrical** — built and tested in CI.
- **Linux** on **x86_64** and **aarch64** (uses `epoll`, `eventfd`, `/dev/shm`, `AF_UNIX`).
- Version `0.7.0`, Apache-2.0.

## Quick start

```bash
# Build (from your workspace root, alongside your other packages)
source /opt/ros/jazzy/setup.bash
colcon build --packages-select rmw_unix_socket_cpp

# Select it at runtime — every process that should talk must set this
source install/setup.bash
export RMW_IMPLEMENTATION=rmw_unix_socket_cpp

# Verify
ros2 run demo_nodes_cpp talker
# ...in another terminal (with the same two env exports):
ros2 run demo_nodes_cpp listener
ros2 doctor --report   # confirms the active middleware
```

Without `RMW_IMPLEMENTATION=rmw_unix_socket_cpp`, rcl loads whatever RMW is the
system default (usually FastDDS) and this implementation is never used. **All**
nodes that need to communicate must select the same RMW — there is no DDS bridge.

## Design at a glance

| Concern | Choice |
|---|---|
| **Transport** | `SOCK_DGRAM` Unix domain sockets in `/tmp/ros2_uds/<domain_id>/`. Message boundaries are free; no connection management. |
| **Discovery** | Single shared-memory file `/dev/shm/ros2_uds_<domain_id>`. No daemon, no multicast. |
| **Locking** | Lock-free registry (per-slot seqlock + atomic state machine); process-local caches use a plain mutex. |
| **Wait** | `epoll` over socket fds + `eventfd` guard conditions. I/O happens inside `rmw_wait`, so a waiting executor gets **no background threads**. |
| **Callbacks** | An endpoint that registers a listener callback is drained by one per-context listener thread, started on that first registration — what `EventsExecutor` needs, since it never calls `rmw_wait`. |
| **Serialization** | CDR via `fastcdr` + `rosidl_typesupport_fastrtps` (the same path as the DDS RMWs). |
| **Stale cleanup** | Dead processes are detected by their pid; their registry entries and socket files are reclaimed on init and on every discovery query. |
| **Tracing** | Emits the standard `tracetools` rmw tracepoints (`rmw_publish`, `rmw_take`, `rmw_publisher_init`, `rmw_subscription_init`), so `ros2 trace`, Trace Compass and CARET follow a message across processes on this RMW exactly as they do on the DDS RMWs. |

Every choice — including the ones that were tried and abandoned — is written up
with rationale in **[DESIGN.md](rmw_unix_socket_cpp/DESIGN.md)**.

## Running across multiple containers

Because discovery and cleanup live in shared kernel resources (`/dev/shm`,
`/tmp`, and the PID namespace), co-located containers must **share** those
namespaces to see each other. Each container also needs `RMW_IMPLEMENTATION` set.

Required per container:

| Requirement | Why |
|---|---|
| `RMW_IMPLEMENTATION=rmw_unix_socket_cpp` | Selects this middleware. |
| `--ipc=host` | All containers share `/dev/shm` → the same discovery registry. |
| `--pid=host` | Cleanup looks up the pid that owns each entry; without a shared PID namespace one container takes another's live endpoints for dead and removes them. |
| `-v /tmp/ros2_uds:/tmp/ros2_uds` | All containers share the socket files data actually flows over. |
| same `ROS_DOMAIN_ID` | The registry file and socket directory are per-domain. |

`docker compose` example:

```yaml
services:
  talker:
    image: my_ros_image
    environment:
      - RMW_IMPLEMENTATION=rmw_unix_socket_cpp
      - ROS_DOMAIN_ID=0
    ipc: host
    pid: host
    volumes:
      - /tmp/ros2_uds:/tmp/ros2_uds
    command: ros2 run demo_nodes_cpp talker

  listener:
    image: my_ros_image
    environment:
      - RMW_IMPLEMENTATION=rmw_unix_socket_cpp
      - ROS_DOMAIN_ID=0
    ipc: host
    pid: host
    volumes:
      - /tmp/ros2_uds:/tmp/ros2_uds
    command: ros2 run demo_nodes_cpp listener
```

`docker run` equivalent:

```bash
docker run --ipc=host --pid=host \
  -e RMW_IMPLEMENTATION=rmw_unix_socket_cpp -e ROS_DOMAIN_ID=0 \
  -v /tmp/ros2_uds:/tmp/ros2_uds \
  my_ros_image ros2 run demo_nodes_cpp talker
```

### Host kernel tuning

Set these on the **host** (they apply to all containers). Without them you get
silent buffer clamps and transient drops under load — fine for small control
messages, but images and point clouds will be dropped.

| Knob | Default | Recommended | Why |
|---|--:|--:|---|
| `net.unix.max_dgram_qlen` | 512 | 4096 | Per-socket pending-datagram cap; bursty fan-out overflows 512. |
| `ulimit -n` (`nofile`) | 1024 | 65536 (hard) | An empty node holds 9 descriptors in Python and 11 in C++; each subscription, service and client adds one. One Nav2 container holds about 1,300. `rmw_init` raises the soft limit to the hard one, so only the hard limit matters. |

```bash
sudo sysctl -w net.unix.max_dgram_qlen=4096
```

See [DESIGN.md → Operational requirements](rmw_unix_socket_cpp/DESIGN.md#operational-requirements)
for the full rationale.

## Limitations

Localhost only; Linux only; no DDS interoperability. Loaned (zero-copy) messages,
dynamic message types, network flow endpoints, and content filtering return
`RMW_RET_UNSUPPORTED`. `deadline`, `lifespan`, and `liveliness` QoS are accepted
but not enforced. Of the QoS status events, `message_lost` and both `matched`
events are reported; deadline, liveliness, incompatible-QoS and
incompatible-type are refused with `RMW_RET_UNSUPPORTED`. Deadline and liveliness
need a clock nothing here runs, and this transport delivers to every
subscription on a topic whatever its QoS or type, so an incompatible-QoS event
would report a failure that does not happen (#92 plans QoS- and type-aware
matching). `rclcpp` catches the refusal for
the handlers it installs by default (with a warning per handler on kilted and
later); on jazzy, a handler for a refused type that the application registers
itself throws. The listener callbacks an `EventsExecutor` needs are supported.

Only 0.7.x releases mix with each other on one domain. For any other upgrade,
restart the whole domain, including the containers that share `/dev/shm`. A
process that finds its domain in use by a version with another registry layout
fails at start, with an error that names the processes to stop.

A child made with `fork()` may exit, but it must not use the nodes it inherited:
it needs a context of its own. End it with `_exit()` (`os._exit()` in Python). A
normal exit can hang in spdlog, the logging library of ROS, whatever the RMW is.

The full list and the reasoning behind each is in
[DESIGN.md → Limitations and Unsupported Features](rmw_unix_socket_cpp/DESIGN.md#limitations-and-unsupported-features).

## Documentation

| Document | What it is |
|---|---|
| **[DESIGN.md](rmw_unix_socket_cpp/DESIGN.md)** | Self-contained design rationale: every wire format, sync primitive, QoS decision, and operational quirk. Start here. |
| **[test/README.md](rmw_unix_socket_cpp/test/README.md)** | Every test in the suite, what it validates, and why it exists. |
| **[test/perf/README.md](rmw_unix_socket_cpp/test/perf/README.md)** | Standalone latency/scale benchmarks (not run by `colcon test`). |

## License

Apache-2.0.
