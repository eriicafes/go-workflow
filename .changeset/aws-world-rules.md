---
"go-workflow": patch
---

The AWS World decides events with the native core's World rules and commits each decision in one DynamoDB transaction conditioned on the items it read.
