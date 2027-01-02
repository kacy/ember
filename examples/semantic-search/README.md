# Semantic search

An e-commerce product catalog pairing HNSW vector search (`VADD_BATCH` and `VSIM`) with hash metadata (`HSET` and `HGETALL`) and a TTL string cache (`SET` and `GET`).

## How it works

Each product is stored under two keys:

- `product:{id}` stores the product's `name`, `category`, `price`, and `description` via `HSET`.
- `products:vecs` stores a 128-dimensional embedding of the product text via `VADD_BATCH`.

For each incoming query, the script:

1. Checks a string cache (`SET` with a 60-second TTL) for a recent identical query.
2. On a cache miss, runs `VSIM` to find the 5 nearest embeddings.
3. Fetches metadata for each match with `HGETALL`.
4. Stores the serialized results in the string cache before returning them.

A repeated identical query reads straight from the string cache in microseconds, skipping the HNSW search.

> In production, embeddings come from a model such as `sentence-transformers` or the OpenAI embeddings API so queries match by meaning (for example, "warm gear for winter camping" surfacing sleeping bags and down jackets). To stay offline and self-contained, `embed()` here generates deterministic SHA-256-seeded unit vectors. The same text always maps to the same vector, so the printed rankings and low cosine scores come from random 128-dimensional geometry instead of semantic similarity.

## Running the example

Build and start Ember with the gRPC listener enabled (vector search and gRPC are built in by default):

```sh
make release
./bin/ember-server --port 6379 --grpc-port 6380
```

Then run the demo:

```sh
cd examples/semantic-search
pip install -r requirements.txt
python main.py
```

## Expected output

The first run prints the `VSIM` search latency (typically a few milliseconds) along with the top 5 matches and their cosine similarity scores. Running the same query again hits the cache and drops to sub-millisecond latency:

```text
query: "warm gear for winter camping"  [4.31ms — vsim search, cached for 60s]
  1. Emergency bivy sack (camping) — $19.99  similarity=0.142
  2. Alpine sleeping bag (camping) — $199.99  similarity=0.098
  ...

--- cache hit demo (repeat query) ---
query: "warm gear for winter camping"  [0.18ms — cache hit]
  1. Emergency bivy sack (camping) — $19.99
  2. Alpine sleeping bag (camping) — $199.99
  ...
```

The similarity scores above come from the deterministic demo pseudo-embeddings. Swapping `embed()` for a real embedding model produces semantic matches with higher cosine similarity.
