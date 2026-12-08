// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package function;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Breadth-first search of a generated Barabási–Albert graph.
 *
 * <p>The Java and .NET versions implement the same steps in the same order, so that they build
 * the same graph and return the same result, checked against one expected checksum:
 *
 * <ul>
 *   <li>Random numbers: SplitMix64 seeded with the input's seed. An integer in [0, n) is the
 *       unsigned remainder of the next 64-bit value divided by n.
 *   <li>Graph: Barabási–Albert with m = 10, as in {@code 501.graph-pagerank}. Nodes 0..m-1 start
 *       without edges; each new node links to m distinct existing nodes, drawn uniformly from the
 *       list of edge endpoints (so proportionally to degree) and kept in the order drawn. A graph
 *       with size <= m + 1 nodes is complete.
 *   <li>Search: from node 0, visiting neighbors in edge insertion order. The result holds the
 *       three lists of igraph's {@code bfs}: the visited nodes in order, the start index of every
 *       layer in that list followed by its length, and the parent of every node, -1 for node 0.
 * </ul>
 */
public class Function {

    private static final int M = 10;

    public Map<String, Object> handler(Map<String, Object> event) {
        int size = ((Number) event.get("size")).intValue();
        long seed =
                event.containsKey("seed")
                        ? ((Number) event.get("seed")).longValue()
                        : System.nanoTime();

        long graphBegin = System.nanoTime();
        Graph graph = barabasiAlbert(size, M, new SplitMix64(seed));
        long graphEnd = System.nanoTime();

        long computeBegin = System.nanoTime();
        List<int[]> search = bfs(graph, 0);
        long computeEnd = System.nanoTime();

        Map<String, Object> measurement = new HashMap<>();
        measurement.put("graph_generating_time", (graphEnd - graphBegin) / 1000);
        measurement.put("compute_time", (computeEnd - computeBegin) / 1000);

        Map<String, Object> result = new HashMap<>();
        result.put("result", search);
        result.put("measurement", measurement);
        return result;
    }

    /** SplitMix64 random number generator. */
    static final class SplitMix64 {
        private long state;

        SplitMix64(long seed) {
            this.state = seed;
        }

        long next() {
            state += 0x9E3779B97F4A7C15L;
            long z = state;
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            return z ^ (z >>> 31);
        }

        /** An integer in [0, bound). */
        int nextInt(int bound) {
            return (int) Long.remainderUnsigned(next(), bound);
        }
    }

    /**
     * Undirected graph in compressed sparse row form: the neighbors of node v are
     * adjacency[offsets[v]] to adjacency[offsets[v + 1] - 1], in edge insertion order.
     */
    static final class Graph {
        final int nodes;
        final int[] offsets;
        final int[] adjacency;

        Graph(int nodes, int[] offsets, int[] adjacency) {
            this.nodes = nodes;
            this.offsets = offsets;
            this.adjacency = adjacency;
        }
    }

    static Graph barabasiAlbert(int size, int m, SplitMix64 random) {
        if (m >= size - 1) {
            int edgeCount = size * (size - 1) / 2;
            int[] from = new int[edgeCount];
            int[] to = new int[edgeCount];
            int e = 0;
            for (int i = 0; i < size; i++) {
                for (int j = 0; j < i; j++) {
                    from[e] = i;
                    to[e] = j;
                    e++;
                }
            }
            return toCsr(size, from, to);
        }

        int edgeCount = m * (size - m);
        int[] from = new int[edgeCount];
        int[] to = new int[edgeCount];
        int e = 0;
        // Endpoints of all edges so far; a uniform draw from it picks a node by its degree.
        int[] endpoints = new int[2 * edgeCount];
        int endpointCount = 0;
        int[] targets = new int[m];
        for (int i = 0; i < m; i++) {
            targets[i] = i;
        }

        for (int source = m; source < size; source++) {
            for (int t = 0; t < m; t++) {
                from[e] = source;
                to[e] = targets[t];
                e++;
                endpoints[endpointCount++] = targets[t];
                endpoints[endpointCount++] = source;
            }
            // The next node's targets; not needed after the last node.
            if (source + 1 < size) {
                int chosen = 0;
                while (chosen < m) {
                    int candidate = endpoints[random.nextInt(endpointCount)];
                    if (!contains(targets, chosen, candidate)) {
                        targets[chosen++] = candidate;
                    }
                }
            }
        }
        return toCsr(size, from, to);
    }

    private static boolean contains(int[] values, int count, int value) {
        for (int i = 0; i < count; i++) {
            if (values[i] == value) {
                return true;
            }
        }
        return false;
    }

    private static Graph toCsr(int nodes, int[] from, int[] to) {
        int[] offsets = new int[nodes + 1];
        for (int e = 0; e < from.length; e++) {
            offsets[from[e] + 1]++;
            offsets[to[e] + 1]++;
        }
        for (int v = 0; v < nodes; v++) {
            offsets[v + 1] += offsets[v];
        }
        int[] adjacency = new int[2 * from.length];
        int[] next = Arrays.copyOf(offsets, nodes);
        for (int e = 0; e < from.length; e++) {
            adjacency[next[from[e]]++] = to[e];
            adjacency[next[to[e]]++] = from[e];
        }
        return new Graph(nodes, offsets, adjacency);
    }

    /** Returns the visited nodes, the layer boundaries and the parents, as igraph's bfs does. */
    static List<int[]> bfs(Graph graph, int root) {
        int[] order = new int[graph.nodes];
        int[] parents = new int[graph.nodes];
        Arrays.fill(parents, -1);
        boolean[] visited = new boolean[graph.nodes];
        List<Integer> layers = new ArrayList<>();

        order[0] = root;
        visited[root] = true;
        int visitedCount = 1;

        int layerBegin = 0;
        while (layerBegin < visitedCount) {
            layers.add(layerBegin);
            int layerEnd = visitedCount;
            for (int i = layerBegin; i < layerEnd; i++) {
                int node = order[i];
                for (int j = graph.offsets[node]; j < graph.offsets[node + 1]; j++) {
                    int neighbor = graph.adjacency[j];
                    if (!visited[neighbor]) {
                        visited[neighbor] = true;
                        parents[neighbor] = node;
                        order[visitedCount++] = neighbor;
                    }
                }
            }
            layerBegin = layerEnd;
        }
        layers.add(visitedCount);

        int[] boundaries = new int[layers.size()];
        for (int i = 0; i < boundaries.length; i++) {
            boundaries[i] = layers.get(i);
        }
        return Arrays.asList(Arrays.copyOf(order, visitedCount), boundaries, parents);
    }
}
