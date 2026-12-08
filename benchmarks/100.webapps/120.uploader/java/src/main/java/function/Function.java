// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package function;

import org.serverlessbench.Storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

public class Function {

    private static final String SEBS_USER_AGENT =
            "SeBS/1.2 (https://github.com/spcl/serverless-benchmarks) SeBS Benchmark Suite/1.2";

    @SuppressWarnings("unchecked")
    public Map<String, Object> handler(Map<String, Object> event) {
        Map<String, Object> bucketConfig = (Map<String, Object>) event.get("bucket");
        Map<String, Object> objectConfig = (Map<String, Object>) event.get("object");
        String bucket = (String) bucketConfig.get("bucket");
        String outputPrefix = (String) bucketConfig.get("output");
        String url = (String) objectConfig.get("url");
        String name = url.substring(url.lastIndexOf('/') + 1);
        Path downloadPath = Paths.get("/tmp", name);

        Storage client = Storage.getInstance();
        try {
            long processBegin = System.nanoTime();
            download(url, downloadPath);
            long size = Files.size(downloadPath);
            long processEnd = System.nanoTime();

            long uploadBegin = System.nanoTime();
            String keyName =
                    client.upload(bucket, joinKey(outputPrefix, name), downloadPath.toString());
            long uploadEnd = System.nanoTime();

            Map<String, Object> result = new HashMap<>();
            result.put("bucket", bucket);
            result.put("url", url);
            result.put("key", keyName);

            Map<String, Object> measurement = new HashMap<>();
            measurement.put("download_time", 0);
            measurement.put("download_size", 0);
            measurement.put("upload_time", microseconds(uploadBegin, uploadEnd));
            measurement.put("upload_size", size);
            measurement.put("compute_time", microseconds(processBegin, processEnd));

            Map<String, Object> response = new HashMap<>();
            response.put("result", result);
            response.put("measurement", measurement);
            return response;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Writes the body of a URL to a file, following redirects as the other implementations do. */
    private static void download(String url, Path destination) throws IOException {
        HttpClient http =
                HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();
        HttpRequest request =
                HttpRequest.newBuilder(URI.create(url))
                        .header("User-Agent", SEBS_USER_AGENT)
                        .build();
        try {
            HttpResponse<Path> response =
                    http.send(request, HttpResponse.BodyHandlers.ofFile(destination));
            if (response.statusCode() != 200) {
                throw new IOException(
                        String.format("Download of %s failed with status %d", url, response.statusCode()));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    /** Joins an object storage prefix and a name, as the other implementations do. */
    private static String joinKey(String prefix, String name) {
        if (prefix == null || prefix.isEmpty()) {
            return name;
        }
        return prefix + "/" + name;
    }

    private static long microseconds(long beginNanos, long endNanos) {
        return (endNanos - beginNanos) / 1000;
    }
}
