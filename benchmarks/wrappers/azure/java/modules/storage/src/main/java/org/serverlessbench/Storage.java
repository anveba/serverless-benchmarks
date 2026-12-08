// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package org.serverlessbench;

import com.azure.core.http.jdk.httpclient.JdkHttpClientProvider;
import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.ListBlobsOptions;

import java.io.IOException;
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

    private final BlobServiceClient client;

    private Storage() {
        // The JDK client is selected explicitly: the benchmark jar is shaded without merging
        // META-INF/services, so the SDK cannot discover a provider at runtime.
        this.client =
                new BlobServiceClientBuilder()
                        .connectionString(System.getenv("STORAGE_CONNECTION_STRING"))
                        .httpClient(new JdkHttpClientProvider().createInstance())
                        .buildClient();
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

    public String upload(String container, String file, String filepath) {
        String keyName = uniqueName(file);
        this.client.getBlobContainerClient(container).getBlobClient(keyName)
                .uploadFromFile(filepath);
        return keyName;
    }

    public void download(String container, String file, String filepath) throws IOException {
        Path destination = Paths.get(filepath);
        Path parent = destination.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.client.getBlobContainerClient(container).getBlobClient(file)
                .downloadToFile(filepath, true);
    }

    /** Downloads every blob with the prefix, recreating the key structure under a path. */
    public void downloadDirectory(String container, String prefix, String path)
            throws IOException {
        BlobContainerClient containerClient = this.client.getBlobContainerClient(container);
        boolean found = false;
        for (BlobItem blob :
                containerClient.listBlobs(new ListBlobsOptions().setPrefix(prefix), null)) {
            found = true;
            download(container, blob.getName(), Paths.get(path, blob.getName()).toString());
        }

        if (!found) {
            throw new IOException(
                    String.format(
                            "No blobs found in container '%s' with prefix '%s'", container,
                            prefix));
        }
    }

    public String uploadStream(String container, String file, byte[] data) {
        String keyName = uniqueName(file);
        this.client.getBlobContainerClient(container).getBlobClient(keyName)
                .upload(BinaryData.fromBytes(data));
        return keyName;
    }

    public byte[] downloadStream(String container, String file) {
        return this.client.getBlobContainerClient(container).getBlobClient(file)
                .downloadContent().toBytes();
    }
}
