// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package org.serverlessbench;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.StorageOptions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;

/**
 * Object storage, the counterpart of the Python wrapper's {@code storage} class.
 *
 * <p>Added to the deployment package only for benchmarks declaring the {@code storage} module,
 * because the SDK dominates the package size and the cold start.
 */
public final class Storage {

    private static Storage instance = null;

    // Fully qualified: the client interface carries the same name as this wrapper.
    private final com.google.cloud.storage.Storage client;

    private Storage() {
        // The default instance uses the HTTP/JSON transport, which is why systems.json can
        // exclude the gRPC transport artifacts that otherwise dominate the jar.
        this.client = StorageOptions.getDefaultInstance().getService();
    }

    /** Created lazily, so the SDK's start-up cost falls into the first invocation. */
    public static synchronized Storage getInstance() {
        if (instance == null) {
            instance = new Storage();
        }
        return instance;
    }

    /** Inserts a random suffix before the file extension, as the other wrappers do. */
    public static String uniqueName(String name) {
        int separator = name.lastIndexOf('/');
        int dot = name.lastIndexOf('.');
        String base = name;
        String extension = "";
        if (dot > separator) {
            base = name.substring(0, dot);
            extension = name.substring(dot);
        }
        String random = UUID.randomUUID().toString().split("-")[0];
        return base + "." + random + extension;
    }

    public String upload(String bucket, String file, String filepath) {
        String keyName = uniqueName(file);
        BlobInfo blob = BlobInfo.newBuilder(BlobId.of(bucket, keyName)).build();
        try {
            this.client.createFrom(blob, Paths.get(filepath));
        } catch (IOException e) {
            // The other wrappers do not declare upload failures, and an identical signature
            // across platforms keeps benchmarks portable.
            throw new UncheckedIOException(e);
        }
        return keyName;
    }

    public void download(String bucket, String file, String filepath) throws IOException {
        Path destination = Paths.get(filepath);
        Path parent = destination.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.client.downloadTo(BlobId.of(bucket, file), destination);
    }

    /** Downloads every object with the prefix, recreating the key structure under a path. */
    public void downloadDirectory(String bucket, String prefix, String path) throws IOException {
        boolean found = false;
        for (Blob blob : this.client.list(bucket, BlobListOption.prefix(prefix)).iterateAll()) {
            found = true;
            download(bucket, blob.getName(), Paths.get(path, blob.getName()).toString());
        }

        if (!found) {
            throw new IOException(
                    String.format(
                            "No objects found in bucket '%s' with prefix '%s'", bucket, prefix));
        }
    }

    public String uploadStream(String bucket, String file, byte[] data) {
        String keyName = uniqueName(file);
        this.client.create(BlobInfo.newBuilder(BlobId.of(bucket, keyName)).build(), data);
        return keyName;
    }

    public byte[] downloadStream(String bucket, String file) {
        return this.client.readAllBytes(BlobId.of(bucket, file));
    }
}
