# semantic search

an e-commerce product catalog showing how to pair HNSW vector search (**VADD_BATCH** / **VSIM**) with hash metadata (**HSET** / **HGETALL**) and a TTL string cache (**SET** / **GET**).

## how it works

each product is stored in two places:

- **HSET** `product:{id}` — name, category, price, description
- **VADD_BATCH** `products:vecs` — 128-dimensional embedding of the product text

on a search query the demo:

1. checks a **string cache** (`SET` with 60-second TTL) for a recent identical query
2. on a cache miss, runs **VSIM** to find the 5 nearest embeddings
3. fetches full metadata with **HGETALL** for each match
4. stores the result in the cache before returning

the second identical query hits the string cache and returns in microseconds rather than going through the HNSW index.

> in a real system the embeddings would come from sentence-transformers or the openai embeddings api so queries match by meaning (e.g. "warm gear for winter camping" surfacing sleeping bags and down jackets). to stay self-contained and offline, `embed()` here generates deterministic SHA-256-seeded unit vectors — the same text always maps to the same vector, so rankings and low cosine similarities reflect random 128-dim geometry rather than true semantic relevance.

## run it

start ember with both the `grpc` and `vector` features enabled:

```sh
cargo build --release --features grpc,vector
./target/release/ember-server
```

then run the demo:

```sh
cd examples/semantic-search
pip install -r requirements.txt
python main.py
```

## what to look for

the first run of a query shows the vsim search time (typically a few milliseconds) along with the top-5 nearest neighbors and their cosine similarity scores. repeat the same query and the timing drops to sub-millisecond — the cache line shows `cache hit` and prints the cached results directly:

```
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

*(the illustrative similarity values above reflect the deterministic demo pseudo-embeddings; swapping `embed()` for a real embedding model yields semantic matches with much higher cosine similarity.)*
