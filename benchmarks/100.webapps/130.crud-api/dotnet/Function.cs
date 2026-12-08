// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
using System;
using System.Text.Json.Nodes;
using ServerlessBench;

namespace Benchmark;

public class Function
{
    private const string TableName = "shopping_cart";

    public JsonObject Handler(JsonObject input)
    {
        NoSQL client = NoSQL.GetInstance();
        var results = new JsonArray();

        foreach (JsonNode? request in input["requests"]!.AsArray())
        {
            string route = request!["route"]!.GetValue<string>();
            JsonObject body = request["body"]!.AsObject();
            string cartId = body["cart"]!.GetValue<string>();
            JsonNode result;

            switch (route)
            {
                case "PUT /cart":
                    AddProduct(client, cartId, body);
                    result = new JsonObject();
                    break;
                case "GET /cart/{id}":
                    result = client.Get(
                        TableName,
                        ("cart_id", cartId),
                        ("product_id", request["path"]!["id"]!.GetValue<string>()));
                    break;
                case "GET /cart":
                    result = QueryProducts(client, cartId);
                    break;
                default:
                    throw new ArgumentException($"Unknown request route: {route}");
            }

            results.Add(result);
        }

        return new JsonObject { ["result"] = results };
    }

    private static void AddProduct(NoSQL client, string cartId, JsonObject body)
    {
        var data = new JsonObject
        {
            ["name"] = body["name"]!.DeepClone(),
            ["price"] = body["price"]!.DeepClone(),
            ["quantity"] = body["quantity"]!.DeepClone(),
        };

        client.Insert(
            TableName,
            ("cart_id", cartId),
            ("product_id", body["product_id"]!.GetValue<string>()),
            data);
    }

    private static JsonObject QueryProducts(NoSQL client, string cartId)
    {
        var products = new JsonArray();
        double priceSum = 0;
        double quantitySum = 0;

        foreach (JsonObject product in client.Query(TableName, ("cart_id", cartId), "product_id"))
        {
            products.Add(product["name"]!.GetValue<string>());
            double quantity = product["quantity"]!.GetValue<double>();
            priceSum += product["price"]!.GetValue<double>() * quantity;
            quantitySum += quantity;
        }

        return new JsonObject
        {
            ["products"] = products,
            ["total_cost"] = priceSum,
            ["avg_price"] = quantitySum > 0 ? priceSum / quantitySum : 0.0,
        };
    }
}
