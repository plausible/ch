## Rerun the client benchmarks

For insert rankings, compression or comparisons starting from rows, use the [controlled insert suite](bench/ch-bench/controlled/README.md) first. Apply all three patches before building. Run the pageview and Rust log suites serially on the dedicated synchronous server. Keep the Ch bulk, streaming and fixed-schema variants separate. Report the codec, level and whether compression happens in HTTP, the native protocol or Parquet.

For Zstd input sizing or fragmentation, follow [the adaptive block comparison](bench/clients/probes/zstd/blocks/README.md).
For Logflare logs, follow [bench/clients/logs/README.md](bench/clients/logs/README.md). Use the upstream fixture, run smoke and full, and compare the matching gzip and pre-encoded cases first.
For ch-bench, cross-language or pageview requests, follow [bench/ch-bench/README.md](bench/ch-bench/README.md).
Apply the patches to the pinned ClickHouse/ch-bench revision in a fresh directory. Run smoke, then full or the requested subset.
For the Elixir comparison, follow [bench/clients/README.md](bench/clients/README.md).
Run its smoke check first, then its full suite unless the request specifies the original comparison.
For a request to rerun all benchmarks, run the controlled and earlier suites serially.
Keep new output separate from the recorded samples. Report the revision, host and server versions, trial counts, medians, checks and any differences from the recorded setup.

## Agent skills

### Issue tracker

Track issues and specs in GitHub Issues for `plausible/ch`. See [the tracker guide](docs/agents/issue-tracker.md).

### Triage labels

Use the five default labels in [the triage guide](docs/agents/triage-labels.md).

### Domain docs

Ch uses one glossary and one set of architecture decision records. See [the domain guide](docs/agents/domain.md).
