# Release notes

<!-- do not remove -->

## 0.2.44

### Bug Fixes

- Import `SpecParser` from `fastspec.spec` and clarify `SessionClient.kernel` usage ([#58](https://github.com/AnswerDotAI/jupyasyncclient/pull/58)), thanks to [@jph00](https://github.com/jph00)


## 0.2.43

### Bug Fixes

- Reject submissions while a kernel websocket reconnects ([#57](https://github.com/AnswerDotAI/jupyasyncclient/pull/57)), thanks to [@jph00](https://github.com/jph00)


## 0.2.42

### Bug Fixes

- Keep saved SSH connections intact during config-only setup ([#56](https://github.com/AnswerDotAI/jupyasyncclient/pull/56)), thanks to [@jph00](https://github.com/jph00)


## 0.2.40

### Bug Fixes

- Find SSH public keys for dotted identity names and support scoped gateways ([#55](https://github.com/AnswerDotAI/jupyasyncclient/pull/55)), thanks to [@jph00](https://github.com/jph00)


## 0.2.39

### Bug Fixes

- Distinguish an empty saved SSH session from an unknown alias ([#54](https://github.com/AnswerDotAI/jupyasyncclient/pull/54)), thanks to [@jph00](https://github.com/jph00)


## 0.2.38

### Bug Fixes

- Preserve execution IDs and allow callbacks to close their own client ([#53](https://github.com/AnswerDotAI/jupyasyncclient/pull/53)), thanks to [@jph00](https://github.com/jph00)


## 0.2.37

### Bug Fixes

- Replace stale SSH gateway tokens on reconnect ([#52](https://github.com/AnswerDotAI/jupyasyncclient/pull/52)), thanks to [@jph00](https://github.com/jph00)


## 0.2.36

### Bug Fixes

- Keep saved SSH credentials on their host and preserve adjacent config blocks ([#51](https://github.com/AnswerDotAI/jupyasyncclient/pull/51)), thanks to [@jph00](https://github.com/jph00)


## 0.2.35

### New Features

- Remove deprecated ipyfuncs examples and dev dependency ([#49](https://github.com/AnswerDotAI/jupyasyncclient/pull/49)), thanks to [@jph00](https://github.com/jph00)

### Bug Fixes

- Preserve shared SSH host configuration ([#50](https://github.com/AnswerDotAI/jupyasyncclient/pull/50)), thanks to [@jph00](https://github.com/jph00)


## 0.2.34

### New Features

- Remove `headers_` parameter from `start_kernel` and `restart_kernel` ([#47](https://github.com/AnswerDotAI/jupyasyncclient/issues/47))


## 0.2.33

### New Features

- Add Unix domain socket support across kernel, terminal, HTTP, and SSH clients ([#46](https://github.com/AnswerDotAI/jupyasyncclient/pull/46)), thanks to [@jph00](https://github.com/jph00)
- Use star re-exports in __init__.py, export DeadKernelError, and migrate to fastship ([#44](https://github.com/AnswerDotAI/jupyasyncclient/pull/44)), thanks to [@jph00](https://github.com/jph00)


## 0.2.32

### New Features

- Add JupyAsyncSessionsClient and `start_gateway`, switch default spec to `jg_spec`, and support notebooks in JupyAsyncFilesClient ([#43](https://github.com/AnswerDotAI/jupyasyncclient/issues/43))


## 0.2.30

### New Features

- Switch JupyAsyncTerminalClient to terminado JSON-array protocol at /terminals/websocket/{name} for Jupyter Server compatibility ([#41](https://github.com/AnswerDotAI/jupyasyncclient/issues/41))


## 0.2.29

### Bugs Squashed

- Bug fix `_ws_ssl` returns None when verify is Truthy ([#39](https://github.com/AnswerDotAI/jupyasyncclient/pull/39)), thanks to [@RensDimmendaal](https://github.com/RensDimmendaal)


## 0.2.27

### New Features

- Remove kernel managers in favor of JupyAsyncKernelClient.connect, clean up on failed connect, add per-request headers_ to start/restart ([#38](https://github.com/AnswerDotAI/jupyasyncclient/issues/38))


## 0.2.26

### New Features

- Add extract and `delete_source` options to post/copy, support root destination via `post_root` ([#37](https://github.com/AnswerDotAI/jupyasyncclient/issues/37))


## 0.2.25

### New Features

- Add `cell_id` support to execute for running saved cells, headers param to connect ([#36](https://github.com/AnswerDotAI/jupyasyncclient/issues/36))


## 0.2.24

### New Features

- Add command method for semantic message ops, move op in `apply_ops`, and honor `output_changed` so updates keep live outputs ([#35](https://github.com/AnswerDotAI/jupyasyncclient/issues/35))


## 0.2.23

### New Features

- Add comm-based HTTP transport and request helpers, bundle public Jupyter-subset spec, pass `body_`/`query_` args, require spec for cells client ([#34](https://github.com/AnswerDotAI/jupyasyncclient/issues/34))


## 0.2.22

### New Features

- Add frontmatter, import, caller, refresh and `run_cells` endpoints to API spec ([#33](https://github.com/AnswerDotAI/jupyasyncclient/issues/33))


## 0.2.21

### New Features

- Use jupywire `to_frame`/`from_frame`, fail waits on ws loss with `on_reconnect` hook, add spec/`default_timeout` options, drop files search/`_op` ([#32](https://github.com/AnswerDotAI/jupyasyncclient/issues/32))


## 0.2.20

### Bugs Squashed

- frames now propagates connection errors instead of silently suppressing ConnectionClosed ([#31](https://github.com/AnswerDotAI/jupyasyncclient/issues/31))


## 0.2.19

### New Features

- Add `up`, `refs` and `max_tokens` to the cells `view`, and default `kernel_name` to `py` ([#30](https://github.com/AnswerDotAI/jupyasyncclient/pull/30)), thanks to [@jph00](https://github.com/jph00)


## 0.2.18

### New Features

- Add before/after cell selection params to the cells API client and spec ([#29](https://github.com/AnswerDotAI/jupyasyncclient/issues/29))


## 0.2.17

### New Features

- Kernel ownership now set from `create_kernel` status (201 new, 200 reused); path/cwd coerced to str; chainable `start_channels`/`wait_for_ready` ([#28](https://github.com/AnswerDotAI/jupyasyncclient/issues/28))


## 0.2.16

### New Features

- Drop hash-based conditional writes and gateway replay; add kernel-addressed cells client with section/ancestors selection and meta op ([#27](https://github.com/AnswerDotAI/jupyasyncclient/issues/27))


## 0.2.15

### New Features

- Treat dead-state kernels as not alive, fail waiters when reconnect is off, only 404 kills reconnect, normalize cell fields in `apply_ops` ([#26](https://github.com/AnswerDotAI/jupyasyncclient/issues/26))


## 0.2.14

### New Features

- Add fields query param to /api/search for ancestor-walk content ([#25](https://github.com/AnswerDotAI/jupyasyncclient/issues/25))


## 0.2.13

### New Features

- search wrapper, `list_kernels` forwards its filters, and the regenerated spec ([#24](https://github.com/AnswerDotAI/jupyasyncclient/pull/24)), thanks to [@jph00](https://github.com/jph00)


## 0.2.12

### New Features

- Import APIError from fasttransport ([#23](https://github.com/AnswerDotAI/jupyasyncclient/pull/23)), thanks to [@jph00](https://github.com/jph00)


## 0.2.11

### New Features

- Support stable subshell ids in `create_subshell`, rename eval flags ([#22](https://github.com/AnswerDotAI/jupyasyncclient/issues/22))


## 0.2.10

### New Features

- Teach the streaming run() in the core notebook ([#21](https://github.com/AnswerDotAI/jupyasyncclient/pull/21)), thanks to [@jph00](https://github.com/jph00)


## 0.2.9

### New Features

- Add OpenAPI-derived kwargs to kernel list/start methods via delegates ([#20](https://github.com/AnswerDotAI/jupyasyncclient/issues/20))
- Add `on_stdin` callback to scope `input_request` handling to a single run ([#18](https://github.com/AnswerDotAI/jupyasyncclient/issues/18))


## 0.2.8

### New Features

- Move message routing to jupywire RouterOps: awaitable `*_request` senders, collecting run(), JmsgQueues for pull-style consumers ([#17](https://github.com/AnswerDotAI/jupyasyncclient/issues/17))
- Add JupyAsyncKernelClient.model to fetch the gateway kernel model, and use it in `is_alive` and reconnect checks ([#16](https://github.com/AnswerDotAI/jupyasyncclient/issues/16))
- Add `build_spec` to regenerate the bundled rustygate spec from a running gateway openapi.json ([#14](https://github.com/AnswerDotAI/jupyasyncclient/issues/14))
- Replace hand-rolled HTTP calls with spec-generated OpenAPI ops from bundled rustygate spec across kernel, terminal, and files clients ([#13](https://github.com/AnswerDotAI/jupyasyncclient/issues/13))
- Remove priority param from reply() ([#12](https://github.com/AnswerDotAI/jupyasyncclient/issues/12))


## 0.2.7

### New Features

- Send requests at call time, add release() for held executes, unique/parents file options, and `jmsg_for`/`jmsg_flush` message helpers ([#11](https://github.com/AnswerDotAI/jupyasyncclient/issues/11))


## 0.2.6

### New Features

- Add JupyAsyncFilesClient.edit, drop conditional apply, make `apply_ops` bend like the server, and coerce Path args to str ([#10](https://github.com/AnswerDotAI/jupyasyncclient/issues/10))


## 0.2.5

### New Features

- Flush pending sends on aclose, auto-close after `shutdown_kernel`, add `jmsg_flush` and `jmsg_for` pred, drop drain from `wait_for_ready` ([#9](https://github.com/AnswerDotAI/jupyasyncclient/issues/9))


## 0.2.4

### New Features

- Replace httpx client plumbing with fasttransport AsyncTransport; drop `aclose_http` ([#8](https://github.com/AnswerDotAI/jupyasyncclient/issues/8))


## 0.2.3

### New Features

- Merge iopub/stdin/cells into one jmsg stream with `jmsg_for`; add `kernel_for`, custom `msg_id`, `max_size` ([#7](https://github.com/AnswerDotAI/jupyasyncclient/issues/7))


## 0.2.2

### New Features

- Add files/cells client with cells channel and `apply_ops`, TLS verify option, and switch dev server and docs from jupygate to rustygate ([#6](https://github.com/AnswerDotAI/jupyasyncclient/issues/6))
- Raise DeadKernelError instead of RuntimeError when reconnect probe finds the kernel is gone ([#5](https://github.com/AnswerDotAI/jupyasyncclient/issues/5))


## 0.2.1

### New Features

- Add Run streaming execution API and connect/context-manager startup; add JupyAsyncTerminalClient; make complete/inspect/check awaited helpers ([#4](https://github.com/AnswerDotAI/jupyasyncclient/issues/4))


## 0.2.0

### New Features

- Move session serialization to jupywire, add EvalOps mixin with reply/eval sugar and ipyfuncs helpers; replace `jupyter_client` dep ([#3](https://github.com/AnswerDotAI/jupyasyncclient/issues/3))
- Add websocket auto-reconnect with backoff and unsent-payload retry; use fastcore xdumps/`pack_frames` helpers ([#2](https://github.com/AnswerDotAI/jupyasyncclient/issues/2))
- Convert to nbdev; add KernelApi base, docs notebooks, and reply-parenting/fail-pending features ([#1](https://github.com/AnswerDotAI/jupyasyncclient/issues/1))

## 0.1.0

- Init release
