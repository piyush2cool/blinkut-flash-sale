# Tests

Run the unit and configuration-contract tests with:

```bash
mvn test
```

The inventory concurrency invariant must be exercised against PostgreSQL by the
`load/k6_flash_sale.js` run. Do not treat H2 or an in-memory mock as evidence
for row-lock behavior; use the provided Compose stack or a PostgreSQL-backed
deployment for that test.
