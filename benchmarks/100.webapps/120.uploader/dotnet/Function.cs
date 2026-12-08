// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
using System;
using System.Diagnostics;
using System.IO;
using System.Net.Http;
using System.Text.Json.Nodes;
using ServerlessBench;

namespace Benchmark;

public class Function
{
    private const string SebsUserAgent =
        "SeBS/1.2 (https://github.com/spcl/serverless-benchmarks) SeBS Benchmark Suite/1.2";

    private static readonly HttpClient Http = new();

    public JsonObject Handler(JsonObject input)
    {
        string bucket = GetString(input, "bucket", "bucket");
        string outputPrefix = GetString(input, "bucket", "output");
        string url = GetString(input, "object", "url");
        string name = url.Substring(url.LastIndexOf('/') + 1);
        string downloadPath = Path.Combine("/tmp", name);

        Storage client = Storage.GetInstance();

        long processBegin = Stopwatch.GetTimestamp();
        Download(url, downloadPath);
        long size = new FileInfo(downloadPath).Length;
        long processEnd = Stopwatch.GetTimestamp();

        long uploadBegin = Stopwatch.GetTimestamp();
        string keyName = client.Upload(bucket, JoinKey(outputPrefix, name), downloadPath);
        long uploadEnd = Stopwatch.GetTimestamp();

        return new JsonObject
        {
            ["result"] = new JsonObject
            {
                ["bucket"] = bucket,
                ["url"] = url,
                ["key"] = keyName,
            },
            ["measurement"] = new JsonObject
            {
                ["download_time"] = 0,
                ["download_size"] = 0,
                ["upload_time"] = Microseconds(uploadBegin, uploadEnd),
                ["upload_size"] = size,
                ["compute_time"] = Microseconds(processBegin, processEnd),
            },
        };
    }

    // Writes the body of a URL to a file; HttpClient follows redirects, as the other
    // implementations do.
    private static void Download(string url, string destination)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, url);
        request.Headers.Add("User-Agent", SebsUserAgent);
        using HttpResponseMessage response = Http
            .Send(request, HttpCompletionOption.ResponseHeadersRead);
        response.EnsureSuccessStatusCode();
        using Stream body = response.Content.ReadAsStream();
        using FileStream file = File.Create(destination);
        body.CopyTo(file);
    }

    private static string GetString(JsonObject input, string section, string field) =>
        input[section]?[field]?.GetValue<string>()
        ?? throw new ArgumentException($"expected a string in '{section}.{field}'");

    // Joins an object storage prefix and a name, as the other implementations do.
    private static string JoinKey(string prefix, string name) =>
        string.IsNullOrEmpty(prefix) ? name : $"{prefix}/{name}";

    private static long Microseconds(long begin, long end) =>
        (long)Stopwatch.GetElapsedTime(begin, end).TotalMicroseconds;
}
