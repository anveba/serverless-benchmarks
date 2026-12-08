// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Text.Json.Nodes;

namespace Benchmark;

// Breadth-first search of a generated Barabási–Albert graph.
//
// The Java and .NET versions implement the same steps in the same order, so that they build the
// same graph and return the same result, checked against one expected checksum:
// - Random numbers: SplitMix64 seeded with the input's seed. An integer in [0, n) is the
//   unsigned remainder of the next 64-bit value divided by n.
// - Graph: Barabási–Albert with m = 10, as in 501.graph-pagerank. Nodes 0..m-1 start without
//   edges; each new node links to m distinct existing nodes, drawn uniformly from the list of
//   edge endpoints (so proportionally to degree) and kept in the order drawn. A graph with
//   size <= m + 1 nodes is complete.
// - Search: from node 0, visiting neighbors in edge insertion order. The result holds the three
//   lists of igraph's bfs: the visited nodes in order, the start index of every layer in that
//   list followed by its length, and the parent of every node, -1 for node 0.
public class Function
{
    private const int M = 10;

    public JsonObject Handler(JsonObject input)
    {
        int size = input["size"]?.GetValue<int>()
            ?? throw new ArgumentException("expected a number in 'size'");
        ulong seed = (ulong)(input["seed"]?.GetValue<long>() ?? Stopwatch.GetTimestamp());

        long graphBegin = Stopwatch.GetTimestamp();
        Graph graph = BarabasiAlbert(size, M, new SplitMix64(seed));
        long graphEnd = Stopwatch.GetTimestamp();

        long computeBegin = Stopwatch.GetTimestamp();
        (int[] order, int[] boundaries, int[] parents) = Bfs(graph, 0);
        long computeEnd = Stopwatch.GetTimestamp();

        return new JsonObject
        {
            ["result"] = new JsonArray(ToJson(order), ToJson(boundaries), ToJson(parents)),
            ["measurement"] = new JsonObject
            {
                ["graph_generating_time"] = Microseconds(graphBegin, graphEnd),
                ["compute_time"] = Microseconds(computeBegin, computeEnd),
            },
        };
    }

    private static JsonArray ToJson(int[] values)
    {
        var array = new JsonArray();
        foreach (int value in values)
        {
            array.Add(value);
        }
        return array;
    }

    private static long Microseconds(long begin, long end) =>
        (long)Stopwatch.GetElapsedTime(begin, end).TotalMicroseconds;

    // SplitMix64 random number generator.
    private sealed class SplitMix64
    {
        private ulong state;

        public SplitMix64(ulong seed) => state = seed;

        public ulong Next()
        {
            state += 0x9E3779B97F4A7C15UL;
            ulong z = state;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return z ^ (z >> 31);
        }

        // An integer in [0, bound).
        public int NextInt(int bound) => (int)(Next() % (ulong)bound);
    }

    // Undirected graph in compressed sparse row form: the neighbors of node v are
    // Adjacency[Offsets[v]] to Adjacency[Offsets[v + 1] - 1], in edge insertion order.
    private sealed record Graph(int Nodes, int[] Offsets, int[] Adjacency);

    private static Graph BarabasiAlbert(int size, int m, SplitMix64 random)
    {
        if (m >= size - 1)
        {
            int completeCount = size * (size - 1) / 2;
            int[] completeFrom = new int[completeCount];
            int[] completeTo = new int[completeCount];
            int c = 0;
            for (int i = 0; i < size; i++)
            {
                for (int j = 0; j < i; j++)
                {
                    completeFrom[c] = i;
                    completeTo[c] = j;
                    c++;
                }
            }
            return ToCsr(size, completeFrom, completeTo);
        }

        int edgeCount = m * (size - m);
        int[] from = new int[edgeCount];
        int[] to = new int[edgeCount];
        int e = 0;
        // Endpoints of all edges so far; a uniform draw from it picks a node by its degree.
        int[] endpoints = new int[2 * edgeCount];
        int endpointCount = 0;
        int[] targets = new int[m];
        for (int i = 0; i < m; i++)
        {
            targets[i] = i;
        }

        for (int source = m; source < size; source++)
        {
            for (int t = 0; t < m; t++)
            {
                from[e] = source;
                to[e] = targets[t];
                e++;
                endpoints[endpointCount++] = targets[t];
                endpoints[endpointCount++] = source;
            }
            // The next node's targets; not needed after the last node.
            if (source + 1 < size)
            {
                int chosen = 0;
                while (chosen < m)
                {
                    int candidate = endpoints[random.NextInt(endpointCount)];
                    if (!Contains(targets, chosen, candidate))
                    {
                        targets[chosen++] = candidate;
                    }
                }
            }
        }
        return ToCsr(size, from, to);
    }

    private static bool Contains(int[] values, int count, int value)
    {
        for (int i = 0; i < count; i++)
        {
            if (values[i] == value)
            {
                return true;
            }
        }
        return false;
    }

    private static Graph ToCsr(int nodes, int[] from, int[] to)
    {
        int[] offsets = new int[nodes + 1];
        for (int e = 0; e < from.Length; e++)
        {
            offsets[from[e] + 1]++;
            offsets[to[e] + 1]++;
        }
        for (int v = 0; v < nodes; v++)
        {
            offsets[v + 1] += offsets[v];
        }
        int[] adjacency = new int[2 * from.Length];
        int[] next = offsets[..nodes];
        for (int e = 0; e < from.Length; e++)
        {
            adjacency[next[from[e]]++] = to[e];
            adjacency[next[to[e]]++] = from[e];
        }
        return new Graph(nodes, offsets, adjacency);
    }

    // Returns the visited nodes, the layer boundaries and the parents, as igraph's bfs does.
    private static (int[], int[], int[]) Bfs(Graph graph, int root)
    {
        int[] order = new int[graph.Nodes];
        int[] parents = new int[graph.Nodes];
        Array.Fill(parents, -1);
        bool[] visited = new bool[graph.Nodes];
        var layers = new List<int>();

        order[0] = root;
        visited[root] = true;
        int visitedCount = 1;

        int layerBegin = 0;
        while (layerBegin < visitedCount)
        {
            layers.Add(layerBegin);
            int layerEnd = visitedCount;
            for (int i = layerBegin; i < layerEnd; i++)
            {
                int node = order[i];
                for (int j = graph.Offsets[node]; j < graph.Offsets[node + 1]; j++)
                {
                    int neighbor = graph.Adjacency[j];
                    if (!visited[neighbor])
                    {
                        visited[neighbor] = true;
                        parents[neighbor] = node;
                        order[visitedCount++] = neighbor;
                    }
                }
            }
            layerBegin = layerEnd;
        }
        layers.Add(visitedCount);

        return (order[..visitedCount], layers.ToArray(), parents);
    }
}
