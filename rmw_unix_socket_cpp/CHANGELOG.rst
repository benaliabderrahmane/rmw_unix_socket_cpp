^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
Changelog for package rmw_unix_socket_cpp
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Forthcoming
-----------

**Added**

* **CI runs the tests that ROS 2 has for every RMW.** 131 of the 151 cases of
  ``test_rmw_implementation`` pass, 9 skip themselves, and 11 are known gaps,
  listed in ``ci.yml``. The tests of this package also run with queue lengths of
  10 and 5540 messages, and a Jenkins job runs them against the ROS 2 nightly.
* **A security policy.** ``SECURITY.md`` says how to report a vulnerability.

**Changed**

* **A source build is optimised by default.** Without a build type,
  ``colcon build`` now makes a Release build.
* **The README says what memory and queues a system needs.** Images travel
  through ``/dev/shm``, so its size is what limits them: 64 MB in a Docker
  container, which is too small for three Full HD cameras. A new example shares
  memory between containers without the host.
* **GitHub releases have no tarballs any more.** The packages come from the ROS
  repositories.
* **A KEEP_LAST subscription no longer logs a warning when it drops its oldest
  message.** That is what KEEP_LAST means. ``message_lost`` still counts it.

**Fixed**

* **Security: another user can no longer choose which files a node deletes or
  creates.** A registry entry names a file, and any process on the domain can
  write it. Cleaning up after a crash deleted the file it named, whatever that
  was, with the rights of the node that cleaned up. A symbolic link in place of
  ``/tmp/ros2_uds`` or of the directory of a domain had a similar effect.
  Entries are no longer used to delete anything, and ``rmw_init`` refuses such a
  link. To keep the sockets elsewhere on purpose, use a bind mount.
* **One subscriber that stops reading no longer silences the others.** Its
  unread messages used up the send buffer that all publishers, services and
  clients of a process share, after about 180 messages of 1 KB. Until it read
  again, the process reached nobody, while ``publish()`` still returned OK. A
  process can now have 40 MB unread before that happens, which one stopped
  subscription cannot reach at the default queue length of 512. A stopped node
  with several subscriptions to messages of tens of KB still can.
* **A large message never arrives with bytes of two messages in it.** This
  could happen to messages from 64 KiB up whose size varies, when a subscriber
  was reading while the publisher wrote the next ones.
* **A message that cannot be decoded is only lost.** One publisher with another
  type on a topic, such as a mistyped ``ros2 topic pub``, made ``spin()`` of
  every Python subscriber raise an error.
* **A busy subscriber gets latched samples that were replaced meanwhile.** With
  a publisher depth of 1 it got 1 of 5 maps of 100 KiB. A late joiner no longer
  misses a sample that is published while it joins, and with a depth of 1 it no
  longer gets an older sample when the newest one could not be latched.
* **A large latched sample is sent through shared memory even when it cannot be
  latched.** It was sent through the socket, which fails above about 400 KB.
* **A subscriber gives back the memory of publishers that ended.** It kept up to
  eight of their shared memory segments. In a container with 64 MB of
  ``/dev/shm``, a Full HD camera could send nothing any more after its second
  restart, and a latched map of 8 MB could be published only eight times, until
  the subscriber was restarted.
* **publish() reports a message above 4 MB that cannot be sent.** With a full
  ``/dev/shm`` and a raised ``net.core.wmem_max`` it returned OK, and the message
  was lost.
* **A late joiner no longer allocates the empty part of a latched cache.** The
  first subscriber of ``/rosout`` made the cache of every publisher grow from
  8 KiB to 1 MiB of ``/dev/shm``.
* **Cleanup and shutdown remove only what is dead, or their own.** Cleaning up
  after a crashed process could remove an endpoint that had just taken its
  place in the registry, which then received nothing. The entries of a process
  that crashed and was not yet collected by its parent are now removed, too:
  clients kept calling its services.
* **A registry in use is never deleted.** A process whose version has another
  registry layout deleted that of the running nodes, and the host was left with
  two graphs that did not see each other. ``rmw_init`` now fails after 2 s, and
  the log names the processes that use the domain.
* **A child made with fork() no longer tears down its parent.** When it ended
  normally, as after ``os.fork()`` and ``sys.exit()`` in Python, the parent went
  on but received nothing. In the other direction, a socket that the parent
  closed while the child still had it open could make ``rmw_wait`` use a full
  CPU core.
* **A process raises its soft limit of open files to the hard one.** The usual
  soft limit of 1024 is not enough for a process with a hundred nodes. When an
  endpoint cannot be created, the error now ends with the reason, such as "Too
  many open files".
* **Running out of memory while publishing returns an error.** ``rmw_publish``
  let the C++ exception out of its C interface.
* **Setting a new-message, request or response callback reports messages that
  still sit unread in the socket.** The call counted only the in-process queue,
  so the rest were reported a moment later by the listener thread. Messages that
  another thread was queueing at that moment are no longer reported twice.
  Running out of memory in that call returns an error instead of ending the
  process.

**Upgrade notes**

* 0.7.1 and 0.7.0 run on the same domain, so nodes can be restarted one by one.
  Each fix works for the processes that run 0.7.1. If a 0.7.0 process fails to
  start at the very moment in which a 0.7.1 process creates the registry, start
  it again.
* ``net.core.wmem_max`` and ``net.core.rmem_max`` can go back to the defaults of
  the system, and ``net.unix.max_dgram_qlen`` to 512.

0.7.0 (2026-12-11)
------------------

**Added**

* **Tests for the graph queries, get_actual_qos and the unsupported stubs.**
  ``test_rmw_graph_queries`` and ``test_rmw_endpoint_api`` call 37 public
  functions that no test called before, 29 of them imported by rcl: the
  ``*_info_by_topic``, ``*_by_node`` and service name queries, the six
  ``*_get_actual_qos`` getters, ``rmw_take_serialized_message_with_info`` and
  ``rmw_get_gid_for_client``. One table test pins the return code of each of
  the 18 stub calls.
* **Tests for bad arguments, junk datagrams and rarely taken branches.**
  ``test_rmw_misuse`` calls the API out of contract (a second init, a node on a
  shut-down context, invalid names, an unknown QoS policy, a bad take count)
  and checks that each call fails with its documented result.
  ``test_rmw_branches`` sends empty, short, unknown-type and oversized
  datagrams, makes epoll refuse an endpoint, empties a service's client cache
  and kills a process without cleanup, then checks that real messages,
  requests and responses still arrive and that the dead process's endpoints
  and latched cache are removed.

**Changed**

* **Init and shutdown follow the rmw contract.** ``rmw_init``
  refuses uninitialized options and a missing enclave, ``rmw_context_fini`` a
  context that was not shut down, and the init options calls refuse an invalid
  allocator, a foreign source and a second fini, in rmw_fastrtps's order. rcl
  already does all of this, so ROS applications are unaffected; code that calls
  the RMW directly must set an enclave and shut down before finalizing.

**Fixed**

* **Build against Rolling's rmw 7.11.4.** ros2/rmw#437 made
  ``rmw_send_response`` take a ``const void *`` response, so our ``void *``
  definition no longer matched the header and the Rolling build farm failed
  with "conflicting declaration of C function". The parameter now follows the
  installed rmw version; jazzy and lyrical are unchanged.
* **rmw_get_clients_info_by_service and rmw_get_servers_info_by_service exist.**
  On rolling and lyrical, rmw declares these two queries and
  ``rmw_implementation`` looks them up in every RMW. We did not export them, so
  each call failed with ``RMW_RET_ERROR`` and "failed to get symbol". They are
  now stubs that return ``RMW_RET_UNSUPPORTED``, like the other calls this RMW
  does not implement; jazzy is unchanged.
* **Bad arguments get the documented error codes instead of a crash.** A zeroed
  allocator or output arrays that are not zero-initialized in the graph queries,
  and a node from another RMW passed to ``rmw_destroy_*``, crashed the process.
  Malformed names, unknown QoS policies, foreign GIDs, unknown nodes in the
  ``*_by_node`` queries and null options returned ``RMW_RET_OK`` or the wrong
  code. test_rmw_implementation, rcl and rcl_action check all of these.
* **The registry fits Docker's default 64 MB /dev/shm.** On Linux 5.14 and later
  a registry this version creates is no longer zero-filled, so it takes only the
  pages in use instead of ~38 MB.
  The build.ros2.org devel jobs died with SIGBUS on the second domain, and a
  container no longer needs ``--shm-size=1g`` for the registry. A full
  ``/dev/shm`` now makes ``rmw_init`` or the entity creation fail instead of
  killing the process. Older kernels commit the whole registry as before, and a
  process that locks its memory with ``mlockall`` still commits all of it.
* **Processes starting a domain together no longer split it.** An exclusive
  ``flock`` decides who sizes and initializes a new registry. Before, a process
  that opened it before its creator had sized it took it for a stale one,
  deleted it and created another, so processes started together could end up on
  different registries. A held lock cannot hang ``rmw_init``: it fails after 2 s.

**Upgrade notes**

* Upgrade every process on a host together. A 0.6.0 process sharing a domain
  with this version can erase this version's registrations when the domain's
  registry is first created, and on a full ``/dev/shm`` it can die with SIGBUS,
  since this version no longer commits the whole registry.
* A registry 0.6.0 created outlives its processes, and this version joins it as
  it is, still taking ~38 MB. To free it, stop every process on the domain and
  remove ``/dev/shm/ros2_uds_<domain_id>``, or reboot.

0.6.0 (2026-11-18)
------------------
The EventsExecutor release, with the message_lost and matched QoS events,
ros2_tracing tracepoints, aarch64 support and a faster receive path. ``rclcpp``'s ``EventsExecutor`` — the default in
``performance_test`` and ``ros2-benchmark-container`` — crashed on every pub/sub
topology, and fixing the crash only turned it into a silent hang: that executor
never calls ``rmw_wait``, and delivery happened exclusively inside ``rmw_wait``, so
nothing ever drained its sockets. Callback-driven delivery now works, and the
four copies of the receive loop that hid the gap are one.

**Added**

* **QoS status events: message_lost and both matched events** (#21).
  ``message_lost`` counts gaps in each publisher's sequence numbers, which every
  datagram already carries: datagrams the kernel or the sender dropped, plus
  large-payload descriptors whose payload was gone. ``matched`` reports the
  endpoints of the other kind on the topic, recomputed from the registry when
  its generation moves, and an endpoint created into existing matches reports
  them, as DDS does. Both work for a waiting executor and through event
  callbacks; the listener watches the doorbell while a matched callback exists.
  This fixes ``ros2 bag record`` on jazzy, which exited at startup because
  rosbag2 always asks for ``message_lost``, and image_pipeline's lazy nodes and
  Nav2's costmap republish, which key off ``matched``. Deadline and liveliness
  (#24, #25), incompatible QoS and incompatible type (#92) stay refused.
* **Listener thread for callback-driven delivery.** An endpoint that registers
  a listener callback is watched by one per-context thread that drains its
  socket and fires the callback with no application thread involved. It is
  started **lazily**, by the first callback registration in the context, so an
  executor that waits registers nothing and the process still starts no
  background thread: ``SingleThreadedExecutor`` and ``MultiThreadedExecutor``
  still start none. Joined in ``rmw_shutdown``.
* **delivery_fd, so a watched endpoint can still sit in a wait set.** The
  listener signals this eventfd strictly *after* enqueueing and ``rmw_wait``
  drains it strictly *before* scanning its queues, which is what stops a wait
  from sleeping on a socket the listener already emptied. Same ordering pair as
  the registry doorbell. **One per wait set**, created in
  ``rmw_create_wait_set``: reading an eventfd drains its whole counter, so a
  single shared fd is a single credit that whichever wait set wakes first
  consumes — including one that gained no work and discards it. Creating it
  with the wait set also means a callback registered while a wait is already
  blocked still has an armed fd to signal. Its cost when no callback is ever
  registered: one eventfd per wait set, read once per ``rmw_wait``.
* **The listener holds up against the calls that race it.** A registration
  that lands while ``rmw_shutdown`` runs cannot restart the thread (a
  ``listener_stopping`` flag checked under ``listener_mutex``); a failed watch
  leaves no callback installed; thread exhaustion at start is returned as an
  error instead of thrown through the C API; a per-endpoint ``drain_mutex``,
  held for the receive loop, keeps a publisher's messages in order when the
  listener and an ``rmw_wait``/``rmw_take`` drain the same socket; and
  ``listener_registration_mutex`` serialises concurrent set and clear calls on
  one endpoint so its callback and its socket watch always agree.
* **ros2_tracing tracepoints** (#74). ``rmw_publisher_init``,
  ``rmw_subscription_init``, ``rmw_publish`` and ``rmw_take`` are emitted as in
  ``rmw_cyclonedds`` and ``rmw_fastrtps``, so ``ros2 trace``, ``tracetools_analysis``
  and CARET follow a message across processes on this RMW. Both sides pass the
  timestamp already on the wire, so the wire format is unchanged; with no tracing
  session, each call site costs one branch.
* **aarch64 (arm64) support.** CI builds and tests every distro on GitHub's
  arm64 runners as well as x86_64. No source change was needed: there is no
  arch-specific code, and the shared-memory atomics are asserted lock-free on
  both.

**Changed**

* **One socket drain instead of four.** ``drain_endpoint`` replaces
  ``drain_subscription``, ``drain_socket``, and the inline copies in
  ``rmw_take_request`` and ``rmw_take_response``. Each copy had been deciding its
  own policy, which is where the delivery gaps lived. ``DrainTarget`` now carries
  that policy per endpoint.
* **Listener callbacks report a batch count.** One notification per drain
  carrying the number of entries the queue *gained*, rather than one call of
  ``1`` per datagram. ``rmw/event_callback_type.h`` defines ``number_of_events`` as
  the count since the callback was last called and allows ``> 1``. The count is
  growth rather than datagrams read, because it is a take credit: an overflow
  that pushes 100 and pops 90 reports 10, not 100.
* Request and response queues are capped at ``SERVICE_QUEUE_DEPTH`` (100)
  wherever they are filled. ``rmw_wait`` always applied that bound; the take-path
  drains had none.
* ``DESIGN.md`` documents the listener thread and the ``delivery_fd`` ordering, and
  narrows the no-background-threads claim to what it now guarantees.
* CI and the release workflow no longer build Kilted, and it gets no bloom track:
  it reaches end of life around the end of 2026. Jazzy, Rolling and Lyrical remain.

**Performance**

* **rmw_wait no longer reads every guard-condition eventfd** (#85). It read
  each one before blocking and again after waking, whether or not epoll had
  reported it: two ``read()`` calls per guard condition per wait, nearly all
  failing with ``EAGAIN`` — about 40 syscalls per wait for the ~20 guard
  conditions an rclcpp executor passes. epoll already watches those eventfds, so
  a pending trigger is now reported and consumed through it; only a guard
  condition epoll could not watch is still read directly.
  A full batch of 64 ready fds is now followed by a non-blocking sweep in
  blocking waits too, not only when work was already queued, so stale fds a
  wait set armed earlier cannot hide a ready guard condition or socket from a
  zero-timeout wait, and more than 64 ready fds are reported in one wait.
* **Received payload buffers are reused instead of freed per message** (#84).
  Subscriptions, services and clients hand each taken message's buffer back
  and receive the next one into it. Freeing a large payload let glibc return
  it to the kernel, and the next message page-faulted it back in, zeroed. In
  the five-topic fan-in of ``test/perf/bench_take_path``, CPU time per message
  drops by about 55-60 % at 128 KB and 65-75 % at 256 KB to 1 MB, and minor
  page faults go from about 250 per 1 MB message to none.
* **Trade-off: endpoints keep that memory.** An endpoint keeps about its queue
  depth of payload buffers (100 for a service or client), each as large as the
  largest message it held, until it is destroyed; before, they went back to
  the heap after each take. A KEEP_LAST depth-10 subscription that once held
  ten 4 MB messages keeps about 40 MB.
* **Ringing the doorbells no longer walks the registry** (#53). Every registry
  mutation read the ``state`` byte of every slot below ``high_water_slot`` to
  find the few doorbell slots - one strided cache miss per used slot, about 7400
  per mutation on a 200-node launch. Doorbell slots are now marked in a 4 KiB
  bitmap in the registry header, so ringing reads ``high_water_slot / 64``
  contiguous words. ``bench_registry_ring`` (7400 used slots, 4 doorbells, cold
  cache): ~63 us to ~28 us per mutation, and with no doorbell registered ~40 us
  to ~4 us; the cost no longer grows with the number of slots.
* **Large topic payloads are read straight from the publisher's shared-memory
  ring** (#86), as Fast DDS data sharing does. A KEEP_LAST subscription queues
  the payload's descriptor instead of copying the payload into a heap buffer,
  and the take reads the ring record under its seqlock: in place from 512 KiB,
  through one copy below that, as before. ``bench_take_path`` (five-topic
  fan-in, thread CPU per message, median of 5, Zen 3, glibc 2.39):
  512 KiB 63 -> 53 us, 1 MiB 227 -> 196 us, 2 MiB 728 -> 628 us,
  4 MiB 1576 -> 1328 us, 8 MiB 3554 -> 2767 us; 64 to 256 KiB unchanged.
  Read in place, 256 KiB swung from 12 % faster to 22 % slower with the heap's
  address alignment (glibc's ``rep movsb`` is slow at some source/destination
  offsets), which is why payloads under 512 KiB keep the copy.
  **Behaviour change:** a KEEP_LAST depth-N subscription to large messages
  (64 KiB and up) now keeps at most what the publisher's ring still holds (at
  least four records of its largest payload); older queued messages are
  reported through ``message_lost`` by the next drain or take, never delivered.
  KEEP_ALL subscriptions, services and clients still copy large payloads out
  when they arrive, so nothing changes for them. A take that finds a record
  overwritten during an in-place read and nothing else to deliver returns
  ``taken = false`` with its message partly written.

**Fixed**

* **QoS status events are refused honestly.** ``rmw_publisher_event_init`` /
  ``rmw_subscription_event_init`` return ``RMW_RET_UNSUPPORTED`` for every event
  type they do not report (#61) - a refusal ``rclcpp``'s default event handlers
  accept - where
  reporting success made ``EventsExecutor`` crash. ``rmw_event_set_callback`` returned
  a failure with no error message behind it — the ``": error not set"`` half of
  the original ``EventsExecutor`` crash report. ``rmw_take_event``,
  ``rmw_event_set_callback``, both ``*_event_init`` functions and
  ``rmw_subscription_set_on_new_message_callback`` were also missing the
  ``RMW_CHECK_TYPE_IDENTIFIERS_MATCH`` (the service and client callback setters
  already had it). On jazzy, a handler that an application registers itself for a
  refused event type still throws.
* **Services and clients were callback-dead after registration** (#61
  follow-up). ``on_new_request_cb`` and ``on_new_response_cb`` were stored and
  flushed once against an existing backlog, then never fired again by any drain.
* **The rmw_wait drain notified nobody.** Only the ``rmw_take`` path fired a
  subscription's ``on_new_message`` callback, so a callback registered by an
  executor was silent for every message that arrived while a thread sat in
  ``rmw_wait``. It also trimmed to the QoS depth without reporting the overflow.
* **A backlog was flushed twice per registration.** ``rclcpp`` calls the rmw
  setter twice in a row on purpose — a stack temporary, then its permanent
  storage — so the flush in the three ``set_on_new_*_callback`` functions paid the
  same queued messages out for both calls, and a TRANSIENT_LOCAL subscription
  with ten replayed samples handed the executor twenty events. It now flushes
  only when a callback takes over from none.
* **A registry slot could be freed before its teardown finished** (#81).
  ``registry_remove`` and the stale-entry reaper marked a slot empty before tearing
  it down, so another process could claim it in between and have its new entry
  wiped: the endpoint vanished from the graph, and a nameless ghost entry stayed
  behind that made ``rmw_get_service_names_and_types`` return an empty name
  (``foxglove_bridge`` aborts on it). A slot now stays reserved until its teardown
  is done; the shared-memory layout is unchanged.
* **rmw_wait keeps the timeout's sub-millisecond resolution** (#83). The timeout
  was rounded to whole milliseconds, so a 1 kHz timer woke late and ``rclcpp``
  skipped about 6 % of its periods, and a 1.7 ms wait timed out after 1 ms. Waits
  now block with ``epoll_pwait2()`` on a nanosecond deadline, falling back to
  ``epoll_wait()`` where it is unavailable (glibc older than 2.35, kernel older
  than 5.11, or a seccomp profile that blocks it). A 1 kHz ``create_wall_timer``
  now runs 29 999 of 30 000 periods in 30 s instead of 28 174.

**Upgrade notes**

* **Registry layout v5.** The header gains the doorbell bitmap, so its size
  changes: each build replaces a registry created by the other, and the
  two builds then see separate registries and do not discover each other.
  Upgrade every process on a host together, and before the first start stop
  every process that uses the RMW and remove ``/dev/shm/ros2_uds_*`` (a reboot
  does this): processes that start at the same moment and find the old
  registry can race while replacing it, and one of them can then fail in
  ``rmw_init`` ("failed to open shared memory registry") or miss the others.

0.5.0 (2026-08-27)
------------------
The wait/wakeup release. The 200 ms ``rmw_wait`` poll is gone, replaced by an
event-driven doorbell; TRANSIENT_LOCAL latched replay is rebuilt as a pull from
a per-publisher shared-memory ring; and the per-node graph guard conditions that
``rclcpp``'s ``GraphListener`` actually waits on are finally triggered.

**Upgrade together.** See the upgrade notes below — a mixed-build fleet can lose
latched replay and registry wakeups during the rollout window.

**Added**

* **Pull-based TRANSIENT_LOCAL replay** (#60). A latched publisher writes each
  sample into a per-publisher shm ring (``tl_ring``, ``qos.depth``
  per-record-seqlocked slots) at publish time; a late-joining subscription reads
  that ring itself inside ``rmw_create_subscription``. The idle publisher is
  never woken, polled, or rung. History is enqueued before the subscription
  handle returns, so it always precedes live samples. Payloads over
  ``TL_EMBED_CAP`` (1 KiB) ride the existing durable segments as 32-byte
  descriptors; ring bytes are capped at ``TL_RING_MAX_BYTES`` (2 MiB).
* **rmw_subscription_options_t::ignore_local_publications** (#49).
  Previously discarded at creation. Each context now draws a random 64-bit
  ``context_id`` in ``rmw_init`` and embeds it in the trailing 8 bytes of every
  GID, so ``is_same_context()`` answers from bytes already on the wire — no
  extra traffic, no wire-format change. "Local" is the same ``rmw_context_t``,
  per the rmw contract, not merely the same process.
* **Event-driven registry wakeup (doorbell).** Each context binds a doorbell
  socket at ``rmw_init``; every registry mutation sends one octet to every
  registered doorbell strictly *after* bumping the generation, and ``rmw_wait``
  drains its doorbell strictly *before* reading the generation. That ordering
  pair makes a lost wakeup impossible. No new threads, no registry layout
  change.
* **Graph-change triggering of per-node guard conditions** (#43).
* CI: **Lyrical** added to the build & test matrix (#17); CI now also runs on
  ``devel`` pushes and PRs.
* GitHub issue forms and a pull request template (#56).
* Tests: ``test_rmw_wait.cpp`` (new, +648 lines), ``test_shm_transport.cpp``
  (+283), substantial additions to ``test_rmw_qos.cpp`` (+873),
  ``test_rmw_graph.cpp``, ``test_transport.cpp``, ``test_rmw_pub_sub.cpp``, and
  ``test_rmw_service_client.cpp``.

**Changed**

* **VOLATILE late joiners no longer receive latched history.** Pulled records
  are filtered by durability — DDS-correct behaviour. The old push path replayed
  to every subscriber on the topic regardless of its durability QoS.
* The ``ENTRY_DOORBELL`` slot is now registered **lazily**, on the first
  ``rmw_wait`` holding a graph guard condition, so only graph-event consumers
  (``wait_for_service``, ``GraphListener``, rosbag2) pay for registry wakeups.
  Doorbell-slot mutations no longer ring, which removes a K²/2 registration
  mini-storm.
* Removed with the push machinery: ``transient_local_pubs`` (and its mutex),
  ``known_subscriber_paths``, ``CachedMessage`` / the heap message cache,
  ``transient_local_publish``'s replay loop, and the wait-side TL replay block.
* ``registry``: ``teardown_slot`` now ``shm_unlink``\ s ``tl_``-prefixed slot
  paths, and the orphan sweep gained a ``ros2_uds_tl_`` prefix pass.
* ``DESIGN.md`` documents the doorbell wakeup, the graph-event wiring, GID
  composition and context identity, and the TL ring.

**Fixed**

* **rmw_wait timeout contract.** The 200 ms poll bound made every wait
  return ``RMW_RET_TIMEOUT`` at 200 ms regardless of the caller's deadline — a
  600 ms wait returned at 200 ms, and an infinite wait, which must never time
  out, returned ``TIMEOUT``. Idle processes also woke 5×/s. ``RMW_RET_TIMEOUT``
  now surfaces only at the caller's own deadline.
* **rmw_wait reported spurious timeouts** when a drain legitimately yielded
  nothing (an ``ignore_local_publications`` drop, or a shm descriptor whose
  sender is gone).
* **A wait set holding only guard conditions got a null context** and skipped
  the registry check entirely — the shape a publish-only node's executor
  produces. The wait set now stores its context at ``rmw_create_wait_set``.
* **rmw_wait dispatched fds the current call never armed.** The armed-fd
  cache survived across calls and was insert-only, so a guard condition owned by
  another wait set could have its eventfd consumed with the trigger recorded
  nowhere — a permanent lost wakeup that hung ``wait_for_service`` and
  ``GraphListener``. Failed ``epoll_ctl`` ADDs now degrade to polling instead of
  being silently dropped.
* **Dead graph-guard trigger.** ``rmw_wait`` fired
  ``ctx->graph_guard_condition``, a context-level field that is declared and
  never assigned, so the branch was dead code and the object ``rcl`` waits on
  was never triggered (#43).
* **Zero-length datagrams were never dequeued.** ``recv_from`` peeks to size its
  buffer; a zero-length datagram made the peek return 0 and the function bailed
  out. ``MSG_PEEK`` does not consume, so the socket stayed readable forever,
  spinning every wait that polled that fd.
* **Junk datagrams are now consumed atomically.** The zero-length cleanup used a
  blind 1-byte ``recv`` after a separate, non-atomic peek; under a
  ``MultiThreadedExecutor`` a racing drain could consume the peeked datagram and
  the 1-byte ``recv`` would dequeue a real message and silently discard it.
* **Truncated consumes are detected with MSG_TRUNC and dropped.**
  Pre-existing: the consuming ``recv`` omitted ``MSG_TRUNC``, so a
  concurrently-dequeued peek followed by a larger datagram was silently
  truncated to the smaller buffer and delivered as valid.
* **TL: a writer filling a slot the pull scan skipped** opened a sequence gap
  with ``overlapped`` left false, defeating the contiguous-prefix trim.
* **TL: the replay watermark now stops at an unresolvable record.** ``max_seq``
  was fixed before the enqueue loop, so a record whose descriptor could no
  longer be resolved was skipped while its sequence stayed under the watermark —
  the sample was lost, not lapped.
* ``rmw_init``'s stale sweep is now stamped, and the throttle-scope comments
  were corrected.
* Docs: ``TL_RING_MAX_BYTES`` was documented as 1 MiB (it is 2 MiB), and the
  durable-segment budgeting note understated tmpfs sizing for over-cap latched
  samples (a retained 5 MiB sample costs 5 MiB, not "an inode and a couple of
  pages"). Reported by Copilot on #60.

**Performance**

* **rmw_wait drains only the fds epoll reported ready** (#57). It
  previously made three passes over every entity per call — drain every socket,
  re-arm every fd, drain every socket again — roughly 2150 syscalls for a
  719-entity wait set, nearly all returning ``EAGAIN`` or ``EEXIST``.
* **The stale-slot sweep is throttled off the graph query path** (#58).
  ``query_all`` ran ``registry_cleanup_stale`` before every graph query across
  13 call sites, so ``rmw_get_node_names``, ``rmw_count_publishers``,
  ``rmw_count_subscribers``, ``rmw_get_topic_names_and_types`` and the rest each
  walked every live slot, copied 1164 bytes out of each, and ``stat``\ ed
  ``/proc/<pid>``.
* **Launch arithmetic at N=200 nodes:** doorbell datagrams drop from ~100,300
  (19,900 of them from doorbell self-registration alone) to roughly the number
  of graph-event consumers; wake-side registry copies go from
  O(mutations × processes × slots) to zero for plain pub/sub processes.
* Latched-replay latency improves from ~20 ms (doorbell wake) to synchronous at
  subscription creation.

**Upgrade notes**

* **Latched replay across a mixed-build pair is lost.** A 0.5.0 publisher no
  longer push-replays and a pre-0.5.0 subscriber never pulls, so latched replay
  between that pair does not work during a rolling upgrade — upgrade together
  (same precedent as the shm payload flag). Old publisher + new subscriber keeps
  working: an empty ``socket_path`` skips the pull and the old push path still
  delivers.
* **Registry wakeups across a mixed-build fleet can be missed.** A build that
  predates the doorbell bumps the generation but never rings.
* **Containers need --shm-size ≥ 1 GiB** to run the full test suite. The
  64 MB Docker default cannot hold the ~38 MB registry plus the payload rings.

0.4.1 (2026-07-23)
------------------
**Reverted**

* ``fix(rmw_wait): deliver TRANSIENT_LOCAL latched samples to late joiners of
  idle publishers`` (#37). The push-based approach woke the publisher process to
  resend, and the doorbell broadcast it relied on did not scale — every registry
  mutation rang every process, and every wake rescanned the registry, which
  melted 200-node launches. Replaced in 0.5.0 by the pull-based ring (#60).

0.4.0 (2026-07-16)
------------------
**Added**

* **Shared-memory ring transport for large topic payloads**, with CDR
  serialized directly into the ring record.
* **Durable shm segments for large TRANSIENT_LOCAL messages**, including the
  serialized-publish path.
* **Large service request/response payloads routed through shm.**
* ``fork()``-based cross-process shm integration tests.

**Changed**

* The inline-vs-shm send/receive decision unified into two helpers.
* ``DESIGN.md`` expanded into a fuller architecture document (#16); doc/comment
  drift from the merge-readiness audit fixed.
* Repository prepared for open-source release (#15).

**Fixed**

* Contained the inline-path resize; the ring inline fallback is now tested.
* Honest TRANSIENT_LOCAL publish return value.

**Performance**

* Shorter ``cache_mutex`` hold, smaller ring floor, POD-keyed reader cache.

0.3.0 (2026-06-17)
------------------
Audit hardening & registry/fan-out performance.

**Added**

* TRANSIENT_LOCAL replay to late-joining subscribers (#2).
* README.

**Fixed**

* Contained ``fastcdr``/``std`` exceptions in ``serialize()`` so none cross the
  ``extern "C"`` boundary (#4).
* Publish a registry slot's state only after its payload commits under the
  seqlock (#5).
* Deep-copy ``security_options`` in ``rmw_init_options_copy`` to prevent a
  double-free (#6).
* Accumulate the ``rmw_wait`` timeout in ``int64`` so ``RMW_DURATION_INFINITE``
  keeps blocking (#8).
* Write ``rmw_take_sequence`` output at the taken cursor (#7).
* Surface ``EMSGSIZE`` as ``RMW_RET_ERROR`` on publish (#3).
* Assorted P2/P3 hardening and identifier checks, plus dead-code removal (#9).
* Probe ``localhost_only`` via include dirs rather than linked targets, so
  Rolling configure stops aborting.

**Performance**

* Bound query/cleanup scans with a shared high-water mark (#14).
* Filter registry slots by type before the per-slot snapshot copy (#11).
* Copy-on-write subscriber-path cache; prune the stale known-subscriber set on
  graph change (#12).
* Cache ``rmw_service_server_is_available`` on the registry generation (#13).

0.2.0 (2026-05-11)
------------------
Observability.

**Changed**

* Failure paths routed through ``rcutils`` logging.
* ``ament_target_dependencies`` replaced with direct ``target_link_libraries``.
* ``ament_lint_auto`` dropped from the test suite.

**Fixed**

* CI: install ``test_msgs`` explicitly so Rolling stops silently skipping it;
  tell ``rosdep`` to install ``test_depend`` packages; raise ``/dev/shm`` in the
  container to 1 GiB.

0.1.0 (2026-05-11)
------------------
Initial release: a ROS 2 RMW implementation over ``AF_UNIX`` datagram sockets
with a lock-free shared-memory registry.

**Added**

* Lock-free registry via per-slot seqlock + atomic state.
* Cached discovery lookups and scale benchmarks.
* Build & test workflows for Rolling, Jazzy, and Kilted.

**Fixed**

* Guard ``rmw_init_options_t::localhost_only`` behind a CMake probe.
