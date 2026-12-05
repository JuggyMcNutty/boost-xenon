# boost-xenon

Boost 1.90.0's headers with a port of **Boost.Asio** to the Xbox 360 through [xsdk](https://github.com/xenosworks/xsdk),
for [xqbittorrent](https://github.com/JuggyMcNutty/xqbittorrent) (libtorrent). The first commit is upstream's
`boost/` tree unmodified; the port is the commits after it. Everything is header-only: nothing to build.

## What changed (all under `BOOST_ASIO_XSDK`, set by `__XSDK__`)

- **Reactor:** `select_reactor`, with its descriptor sets kept as lists and waited on with one `poll`
  (`detail/xsdk_fd_set_adapter.hpp`, `select_reactor::poll_sets`). xsdk's `select` only takes descriptors under 64,
  and its sockets are numbered from 35 to 266. Its `poll` takes any numbers, but XAM's `select` under it takes at
  most 64 sockets a call, so a wait on more is split into chunks of 64: each is polled without waiting, then the
  first chunk (holding the interrupter) is waited on for up to 5 ms and all are looked at again
  (`BOOST_ASIO_XSDK_POLL_MAX`).
- **Interrupter:** the loopback socket pair (`socket_select_interrupter`), as on Windows, since the console has no
  `pipe` or `eventfd`. XAM refuses to bind 127.0.0.1, so the listener binds 0.0.0.0 and the client connects to
  127.0.0.1, which XAM accepts.
- **Off:** signals (`signal_set` works but never fires; no pipe), `sigaction`, signal blocking, pipes, local sockets,
  serial ports, epoll, eventfd.

The POSIX names Asio needs that xsdk hasn't got (`sys/ioctl.h`, `sys/uio.h`, `sys/un.h`, `sendmsg`/`recvmsg`,
`if_nametoindex`, `getnameinfo`, IPv6 types, …) come from xqbittorrent's `src/compat` (headers on the include path
before xsdk's, and `socket_extra.c`).

## Testing on the host

Defining `BOOST_ASIO_XSDK_REACTOR_ON_HOST` builds the same reactor and interrupter on Linux, so the port's logic is
tested there too. xqbittorrent's `tests/console/asio_check.cpp` is the echo check (100 loopback clients, timers,
cross-thread posts), run on the host in both modes and on the console.

## Licence

Boost Software License 1.0 (`LICENSE_1_0.txt`).
