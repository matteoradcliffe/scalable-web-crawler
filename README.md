# Scalable Web Crawler

A C library that walks a graph of pages using separate POSIX-thread pools for fetching and parsing. The bundled driver reads local files and reports links. The library delegates fetching to a callback, so HTTP requests and URL handling would belong to a different caller.

## How the pipeline works

```mermaid
flowchart LR
    Root[Seed link] --> URLs[Bounded URL queue]
    URLs --> Fetch[Downloader pool]
    Fetch --> Pages[Unbounded page queue]
    Pages --> Parse[Parser pool]
    Parse --> Edges[Edge callback]
    Parse --> Seen[Visited link set]
    Seen -->|New links| URLs
```

- **Downloader workers** pop links from a fixed-capacity circular buffer and call `fetch_fn`. They enqueue the returned link and page buffer together, or retire the link if the fetch returns `NULL`.
- **Parser workers** look for anchors in the form `<a href="name">…</a>`. They report every recognized edge through `edge_fn`. A mutex protects the linked-list visited set, where the check and insertion happen together so each distinct link is queued at most once.
- **Queues and ownership** use mutexes and condition variables. The URL queue blocks producers when full and consumers when empty. The linked-list page queue lets downloaders publish pages without waiting for a parser to make space. A successful enqueue transfers ownership, and parser workers release the page buffers after use.
- **Termination** counts work across both queues and both worker pools. A parser counts each newly discovered link before publishing it and retires its current page after processing those links. At zero outstanding work, the coordinator closes both queues, wakes waiting threads, and joins the workers. A shared failure flag also wakes the coordinator and workers.

## Build and run

Use Linux with GCC, GNU Make, and POSIX threads.

```sh
make -C my-crawler crawl
make -s -C my-crawler run-crawl | sort
```

The included two-page fixture contains a duplicate link and a cycle. The sorted output is:

```text
edge notes:root
edge root:notes
edge root:notes
```

To try your own fixture, create a directory with a file named `root` and one file per destination. Run `LD_LIBRARY_PATH=./my-crawler ./my-crawler/crawl /path/to/fixture` from the repository root. The driver uses four downloaders, four parsers, and a URL capacity of ten. The library’s [API](os-crawler-framework/api.h) exposes those settings and both callbacks.

## Validation and tradeoffs

Built on Debian Linux with GCC 14. The link-cycle example produced the three expected edge records. Three archive fixtures were also checked against independently computed edge lists. Their 7, 165, and 12,896 edge records matched in each of three runs per fixture.

The library compares link strings verbatim. The parser supports the narrow anchor form above, and the driver treats targets as file names, so use trusted local fixtures. The driver prints edges in scheduling-dependent order and does not propagate the library's return code. Concurrent callbacks must be safe for the chosen caller. A burst of fetched pages can grow the page queue, and each visited-set lookup scans a list under one mutex. Those design choices favor a simple pipeline and can limit scale on larger graphs.

## Coursework and attribution

Completed for CSCI 444 at William & Mary. The coursework implementation is in [crawler.c](my-crawler/crawler.c). The course supplied the callback interface and local-file driver. GitHub Copilot helped generate and test parts of the implementation, including queue code. ChatGPT helped organize prompts and review the implementation. The link-cycle fixture was written for this portfolio copy.
