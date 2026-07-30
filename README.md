# Manitoba Water Data

This is a small Rust program that downloads recent water readings from
Environment and Climate Change Canada.

It collects the latest readings for Manitoba and follows every page returned
by the API. It saves each original response under `data/raw` before reading or
checking it, then saves valid observations as Parquet files under
`data/processed/observations`.

## Run it

```sh
cargo run
```

## Check it

```sh
cargo test
cargo clippy -- -D warnings
```

The tests use the saved sample response, so they do not call the live API.
