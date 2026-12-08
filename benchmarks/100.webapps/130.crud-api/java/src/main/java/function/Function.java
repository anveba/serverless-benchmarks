// Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
package function;

import org.serverlessbench.NoSQL;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Function {

    private static final String TABLE_NAME = "shopping_cart";

    @SuppressWarnings("unchecked")
    public Map<String, Object> handler(Map<String, Object> event) {
        NoSQL client = NoSQL.getInstance();
        List<Object> results = new ArrayList<>();

        for (Map<String, Object> request :
                (List<Map<String, Object>>) event.get("requests")) {
            String route = (String) request.get("route");
            Map<String, Object> body = (Map<String, Object>) request.get("body");
            String cartId = (String) body.get("cart");
            Object result;

            if ("PUT /cart".equals(route)) {
                addProduct(client, cartId, body);
                result = new HashMap<String, Object>();
            } else if ("GET /cart/{id}".equals(route)) {
                Map<String, Object> path = (Map<String, Object>) request.get("path");
                result =
                        client.get(
                                TABLE_NAME,
                                Map.entry("cart_id", cartId),
                                Map.entry("product_id", (String) path.get("id")));
            } else if ("GET /cart".equals(route)) {
                result = queryProducts(client, cartId);
            } else {
                throw new RuntimeException("Unknown request route: " + route);
            }

            results.add(result);
        }

        Map<String, Object> response = new HashMap<>();
        response.put("result", results);
        return response;
    }

    private static void addProduct(NoSQL client, String cartId, Map<String, Object> body) {
        Map<String, Object> data = new HashMap<>();
        data.put("name", body.get("name"));
        data.put("price", body.get("price"));
        data.put("quantity", body.get("quantity"));

        client.insert(
                TABLE_NAME,
                Map.entry("cart_id", cartId),
                Map.entry("product_id", (String) body.get("product_id")),
                data);
    }

    private static Map<String, Object> queryProducts(NoSQL client, String cartId) {
        List<String> products = new ArrayList<>();
        double priceSum = 0;
        double quantitySum = 0;

        for (Map<String, Object> product :
                client.query(TABLE_NAME, Map.entry("cart_id", cartId), "product_id")) {
            products.add((String) product.get("name"));
            double quantity = ((Number) product.get("quantity")).doubleValue();
            priceSum += ((Number) product.get("price")).doubleValue() * quantity;
            quantitySum += quantity;
        }

        Map<String, Object> result = new HashMap<>();
        result.put("products", products);
        result.put("total_cost", priceSum);
        result.put("avg_price", quantitySum > 0 ? priceSum / quantitySum : 0.0);
        return result;
    }
}
