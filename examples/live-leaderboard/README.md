# Live leaderboard

A multiplayer game leaderboard with live rank updates. Sorted sets give O(log n) score updates and range queries, and gRPC pub/sub streaming pushes updates to a dashboard without polling.

## How it works

A simulation goroutine posts score updates for 5 players across 10 rounds with `ZADD`, awarding 0 to 50 points per player each round, and publishes a notification to `match:42:updates` after each round. A separate dashboard goroutine holds a gRPC `Subscribe` stream on that channel, fetches the top 10 scores with `ZRANGE` (`-10` to `-1`, sorted descending for display) on every notification, and prints the standings. Match keys carry a 24-hour `EXPIRE` so finished matches clean themselves up.

## Running the example

```sh
cd examples/live-leaderboard
go mod tidy
go run main.go
```

## Expected output

Each round appears in the dashboard within milliseconds of the `ZADD` because updates arrive over the open subscription stream:

```text
[round 1 complete]
  1. nova_runner      47 pts
  2. iron_wolf        38 pts
  3. shadow_knight    29 pts
  4. stellar_ace      21 pts
  5. pixel_rage       14 pts

[round 2 complete]
  1. nova_runner      89 pts
  ...
```
