# Notes

Team: Individual (solo project)

**How to run my image:**

The published Docker image can be pulled and run using:

```bash
docker pull ghcr.io/sumiasalihi/cdc-lab2:b1336932ea1236556038f899174c278fbc9320fe
```

The image contains the distributed system node application. The cluster can be started using Docker Compose with the required environment configuration.

**One design decision and why:**

For Part 6, I used a separate outbound queue for each peer. This allows messages and snapshot markers to be sent in order without blocking the HTTP request handlers when a peer is temporarily unavailable. It helps preserve the correct ordering required by the Chandy-Lamport snapshot algorithm.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 6, I worked on ensuring that transfers and snapshot markers were delivered in the correct order. I used the provided snapshot tests to check whether money in transit was recorded correctly. I added per-peer outbound queues and retry workers to handle temporarily unavailable peers. Both Part 6 tests passed after the changes.

Commit: https://github.com/sumiasalihi/cdc-lab2/commit/b1336932ea1236556038f899174c278fbc9320fe

