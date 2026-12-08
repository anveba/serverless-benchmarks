// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package org.serverlessbench;

import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * NoSQL storage, the counterpart of the Python wrapper's {@code nosql} class.
 *
 * <p>Added to the deployment package only for benchmarks declaring the {@code nosql} module,
 * because the SDK dominates the package size and the cold start.
 *
 * <p>Each benchmark supports up to two keys - one for grouping items, and one for unique
 * identification of each item - which map to the DynamoDB partition and sort keys.
 */
public final class NoSQL {

    private static NoSQL instance = null;

    private final DynamoDbClient client;

    private final Map<String, String> tables = new HashMap<>();

    private NoSQL() {
        // The URL-connection client keeps the jar small; the default client pulls in Netty.
        this.client =
                DynamoDbClient.builder().httpClient(UrlConnectionHttpClient.create()).build();
    }

    /** Created lazily, so the SDK's start-up cost falls into the first invocation. */
    public static synchronized NoSQL getInstance() {
        if (instance == null) {
            instance = new NoSQL();
        }
        return instance;
    }

    /** The deployment's name of a table, passed in an environment variable by SeBS. */
    private String table(String tableName) {
        return this.tables.computeIfAbsent(
                tableName,
                name -> {
                    String variable = "NOSQL_STORAGE_TABLE_" + name;
                    String deployedName = System.getenv(variable);
                    if (deployedName == null) {
                        throw new RuntimeException(
                                String.format(
                                        "Couldn't find an environment variable %s for table %s",
                                        variable, name));
                    }
                    return deployedName;
                });
    }

    public void insert(
            String tableName,
            Map.Entry<String, String> primaryKey,
            Map.Entry<String, String> secondaryKey,
            Map<String, Object> data) {
        Map<String, AttributeValue> item = new HashMap<>();
        for (Map.Entry<String, Object> entry : data.entrySet()) {
            item.put(entry.getKey(), toAttribute(entry.getValue()));
        }
        item.putAll(keys(primaryKey, secondaryKey));

        this.client.putItem(
                PutItemRequest.builder().tableName(table(tableName)).item(item).build());
    }

    public Map<String, Object> get(
            String tableName,
            Map.Entry<String, String> primaryKey,
            Map.Entry<String, String> secondaryKey) {
        Map<String, AttributeValue> item =
                this.client
                        .getItem(
                                GetItemRequest.builder()
                                        .tableName(table(tableName))
                                        .key(keys(primaryKey, secondaryKey))
                                        .build())
                        .item();
        return fromItem(item);
    }

    /** Returns every item sharing a primary key; it does not scan across partitions. */
    public List<Map<String, Object>> query(
            String tableName, Map.Entry<String, String> primaryKey, String secondaryKeyName) {
        List<Map<String, Object>> items = new ArrayList<>();
        for (Map<String, AttributeValue> item :
                this.client
                        .query(
                                QueryRequest.builder()
                                        .tableName(table(tableName))
                                        .keyConditionExpression(primaryKey.getKey() + " = :keyvalue")
                                        .expressionAttributeValues(
                                                Map.of(
                                                        ":keyvalue",
                                                        AttributeValue.fromS(
                                                                primaryKey.getValue())))
                                        .build())
                        .items()) {
            items.add(fromItem(item));
        }
        return items;
    }

    private static Map<String, AttributeValue> keys(
            Map.Entry<String, String> primaryKey, Map.Entry<String, String> secondaryKey) {
        Map<String, AttributeValue> keys = new HashMap<>();
        keys.put(primaryKey.getKey(), AttributeValue.fromS(primaryKey.getValue()));
        keys.put(secondaryKey.getKey(), AttributeValue.fromS(secondaryKey.getValue()));
        return keys;
    }

    @SuppressWarnings("unchecked")
    private static AttributeValue toAttribute(Object value) {
        if (value == null) {
            return AttributeValue.fromNul(true);
        } else if (value instanceof String) {
            return AttributeValue.fromS((String) value);
        } else if (value instanceof Boolean) {
            return AttributeValue.fromBool((Boolean) value);
        } else if (value instanceof Number) {
            return AttributeValue.fromN(value.toString());
        } else if (value instanceof Map) {
            Map<String, AttributeValue> map = new HashMap<>();
            for (Map.Entry<String, Object> entry : ((Map<String, Object>) value).entrySet()) {
                map.put(entry.getKey(), toAttribute(entry.getValue()));
            }
            return AttributeValue.fromM(map);
        } else if (value instanceof List) {
            List<AttributeValue> list = new ArrayList<>();
            for (Object item : (List<Object>) value) {
                list.add(toAttribute(item));
            }
            return AttributeValue.fromL(list);
        }
        throw new IllegalArgumentException("Unsupported attribute type " + value.getClass());
    }

    private static Map<String, Object> fromItem(Map<String, AttributeValue> item) {
        Map<String, Object> data = new HashMap<>();
        for (Map.Entry<String, AttributeValue> entry : item.entrySet()) {
            data.put(entry.getKey(), fromAttribute(entry.getValue()));
        }
        return data;
    }

    private static Object fromAttribute(AttributeValue value) {
        if (value.s() != null) {
            return value.s();
        } else if (value.n() != null) {
            // Numbers are returned as integers where possible, like the Python wrapper.
            BigDecimal number = new BigDecimal(value.n());
            try {
                return number.longValueExact();
            } catch (ArithmeticException e) {
                return number.doubleValue();
            }
        } else if (value.bool() != null) {
            return value.bool();
        } else if (value.hasM()) {
            return fromItem(value.m());
        } else if (value.hasL()) {
            List<Object> list = new ArrayList<>();
            for (AttributeValue item : value.l()) {
                list.add(fromAttribute(item));
            }
            return list;
        }
        return null;
    }
}
