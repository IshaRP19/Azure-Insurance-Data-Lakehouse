# Power BI

`measures.dax` holds the semantic-model measures (claims, collections, loss ratio) that sit on top of the Gold views in
`synapse/02_gold_views.sql`.

Suggested report pages: **Portfolio** (active policies / premium / expiring by product and state), **Claims** (count, approval ratio,
days to report by month), **Collections** (billed vs collected, overdue), **Loss ratio** by product.

The `.pbix` file is not committed (binary, and it would contain data). After you build the report on your own demo environment, add a
screenshot to `docs/images/` and link it from the README.
