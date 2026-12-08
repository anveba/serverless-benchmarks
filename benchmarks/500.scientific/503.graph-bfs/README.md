# 503.graph-bfs - Graph BFS

**Type:** Scientific
**Languages:** Python, C++, Java
**Architecture:** x64, arm64

## Description

The benchmark represents scientific computations offloaded to serverless functions. It uses the `python-igraph` library to generate an input graph and process it with the Breadth-First Search (BFS) algorithm.

The Java version uses the hand-written SplitMix64 generator and Barabási–Albert graph generator of `501.graph-pagerank`, without libraries, and returns the three lists of igraph's `bfs`. It therefore searches a different graph than the other languages, and has its own expected checksums; on the smallest input, where the graph is complete, its output matches igraph's.
