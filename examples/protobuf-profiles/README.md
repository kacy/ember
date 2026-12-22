# Protobuf profiles

A user profile service storing client-serialized protobuf messages in Ember through standard gRPC `SET` and `HSET` calls, with field-level reads and updates that avoid deserializing the full payload on every access.

> Note: this example serializes and deserializes `UserProfile` messages on the client over gRPC (`SET`, `GET`, `HSET`, `HGET`). It does not use Ember's server-side `PROTO.*` commands (`PROTO.SET`, `PROTO.GETFIELD`, etc.), which are available over RESP3 when `ember-server` is built with `--features protobuf` and started with `--protobuf`.

## Storage layout

Each user is stored across two keys with a shared 1-hour TTL:

- `profile:{id}` holds the full client-serialized `UserProfile` protobuf blob written with `SET`.
- `profile:{id}:idx` holds a hash (`HSET`) of frequently read fields (`name`, `email`, `subscription_tier`, and `last_seen`).

Checking `subscription_tier` during authorization takes a single `HGET` on the index hash, without deserializing the protobuf blob or coupling the reader to the message schema. Updating a field patches the index immediately and re-serializes the full blob once while keeping the remaining TTL.

## Running the example

Generate the Python protobuf bindings once, then run the script:

```sh
cd examples/protobuf-profiles
pip install -r requirements.txt
python generate.py
python main.py
```

## Expected output

The initial reads print each user's subscription tier from the hash index, and the upgrade from `free` to `pro` updates both the index and the full serialized message:

```text
stored Marisol Vega (u1001)
stored Tomas Andersson (u1002)
stored Priya Nair (u1003)

u1001  name=Marisol Vega         tier=pro
u1002  name=Tomas Andersson      tier=free
u1003  name=Priya Nair           tier=enterprise

upgrading u1002 to pro...
  full profile: Tomas Andersson — tier=pro
  field index:  tier=pro

u1001  ttl=3598s remaining
u1002  ttl=3598s remaining
u1003  ttl=3598s remaining
```
