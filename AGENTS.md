## Issues

Use GitHub Issues in `plausible/ch` for specs and tickets.

## Verification

Use a disposable ClickHouse database. Give concurrent test runs distinct `CH_DATABASE` values because `test/test_helper.exs` drops and recreates the database. To run the HTTP tests that local runs skip by default, use `mix test test/ch/http_test.exs --include slow`.

For insert benchmarks, start from the same rows and include conversion through server acknowledgement. Match compression settings and report encoding-only timings separately.
