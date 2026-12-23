---
"go-workflow": patch
---

The local, Postgres and AWS Worlds decide retention and `RunsDeleteDataMany` through the World rules. The AWS World deletes runs past `MetadataRetention` through its expiry deliveries, which needs `Scheduler` beyond 15 minutes, in place of the table's TTL.
