# ADR-0002: Backpressure by not reading while replies are unwritten

Status: accepted

## Context
A pipelining client that does not read its replies can make a server buffer unbounded output
(Redis solves this with `client-output-buffer-limit`).

## Decision
Each connection alternates execute → `write_all` → read. Output is flushed every 64 KiB inside a
batch. No separate writer task, no output queue.

## Consequences
- Memory per connection is bounded by construction; TCP flow control pushes back on the client.
- A stuck reader holds one task and one permit until `write_timeout` closes it; other
  connections are unaffected (tested: 100 MiB of unread replies, server wrote < 40 MiB, a second
  client still did 1000 round trips in < 2 s).
- Read and write are not overlapped within one connection; pipelining recovers the throughput.
