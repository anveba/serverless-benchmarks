// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.

// NoSQL storage, the counterpart of the Python wrapper's `nosql` class.
// Added to the deployment package only for benchmarks declaring the `nosql` module,
// because the SDK dominates the package size and the cold start.
//
// Each benchmark supports up to two keys - one for grouping items, and one for unique
// identification of each item - which map to the DynamoDB partition and sort keys.

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Nodes;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace ServerlessBench;

public sealed class NoSQL
{
    private static NoSQL? instance;

    private readonly IAmazonDynamoDB client;

    private readonly Dictionary<string, string> tables = new();

    private NoSQL() => this.client = new AmazonDynamoDBClient();

    // Created lazily, so that the SDK's start-up cost falls into the first invocation.
    public static NoSQL GetInstance() => instance ??= new NoSQL();

    public void Insert(
        string tableName,
        (string Name, string Value) primaryKey,
        (string Name, string Value) secondaryKey,
        JsonObject data)
    {
        Dictionary<string, AttributeValue> item = Keys(primaryKey, secondaryKey);
        foreach (KeyValuePair<string, JsonNode?> entry in data)
        {
            item[entry.Key] = ToAttribute(entry.Value);
        }

        this.client.PutItemAsync(new PutItemRequest
        {
            TableName = Table(tableName),
            Item = item,
        }).GetAwaiter().GetResult();
    }

    public JsonObject Get(
        string tableName,
        (string Name, string Value) primaryKey,
        (string Name, string Value) secondaryKey)
    {
        GetItemResponse response = this.client.GetItemAsync(new GetItemRequest
        {
            TableName = Table(tableName),
            Key = Keys(primaryKey, secondaryKey),
        }).GetAwaiter().GetResult();
        return FromItem(response.Item);
    }

    // Returns every item sharing a primary key; it does not scan across partitions.
    public List<JsonObject> Query(
        string tableName, (string Name, string Value) primaryKey, string secondaryKeyName)
    {
        QueryResponse response = this.client.QueryAsync(new QueryRequest
        {
            TableName = Table(tableName),
            KeyConditionExpression = $"{primaryKey.Name} = :keyvalue",
            ExpressionAttributeValues = new Dictionary<string, AttributeValue>
            {
                [":keyvalue"] = new AttributeValue { S = primaryKey.Value },
            },
        }).GetAwaiter().GetResult();

        var items = new List<JsonObject>();
        foreach (Dictionary<string, AttributeValue> item in response.Items)
        {
            items.Add(FromItem(item));
        }
        return items;
    }

    // The deployment's name of a table, passed in an environment variable by SeBS.
    private string Table(string tableName)
    {
        if (!this.tables.TryGetValue(tableName, out string? deployedName))
        {
            string variable = $"NOSQL_STORAGE_TABLE_{tableName}";
            deployedName = Environment.GetEnvironmentVariable(variable)
                ?? throw new InvalidOperationException(
                    $"Couldn't find an environment variable {variable} for table {tableName}");
            this.tables[tableName] = deployedName;
        }
        return deployedName;
    }

    private static Dictionary<string, AttributeValue> Keys(
        (string Name, string Value) primaryKey, (string Name, string Value) secondaryKey) =>
        new()
        {
            [primaryKey.Name] = new AttributeValue { S = primaryKey.Value },
            [secondaryKey.Name] = new AttributeValue { S = secondaryKey.Value },
        };

    private static AttributeValue ToAttribute(JsonNode? value)
    {
        switch (value?.GetValueKind())
        {
            case JsonValueKind.String:
                return new AttributeValue { S = value!.GetValue<string>() };
            case JsonValueKind.Number:
                return new AttributeValue { N = value!.ToJsonString() };
            case JsonValueKind.True:
            case JsonValueKind.False:
                return new AttributeValue { BOOL = value!.GetValue<bool>() };
            case JsonValueKind.Object:
                var map = new Dictionary<string, AttributeValue>();
                foreach (KeyValuePair<string, JsonNode?> entry in value!.AsObject())
                {
                    map[entry.Key] = ToAttribute(entry.Value);
                }
                return new AttributeValue { M = map };
            case JsonValueKind.Array:
                var list = new List<AttributeValue>();
                foreach (JsonNode? item in value!.AsArray())
                {
                    list.Add(ToAttribute(item));
                }
                return new AttributeValue { L = list };
            default:
                return new AttributeValue { NULL = true };
        }
    }

    private static JsonObject FromItem(Dictionary<string, AttributeValue> item)
    {
        var data = new JsonObject();
        foreach (KeyValuePair<string, AttributeValue> entry in item)
        {
            data[entry.Key] = FromAttribute(entry.Value);
        }
        return data;
    }

    private static JsonNode? FromAttribute(AttributeValue value)
    {
        if (value.S != null)
        {
            return JsonValue.Create(value.S);
        }
        if (value.N != null)
        {
            // Numbers keep the stored representation, so integers stay integers.
            return JsonNode.Parse(value.N);
        }
        if (value.BOOL != null)
        {
            return JsonValue.Create(value.BOOL.Value);
        }
        if (value.M != null)
        {
            return FromItem(value.M);
        }
        if (value.L != null)
        {
            var list = new JsonArray();
            foreach (AttributeValue item in value.L)
            {
                list.Add(FromAttribute(item));
            }
            return list;
        }
        return null;
    }
}
