package com.inventario.stock.update;

import com.microsoft.azure.functions.*;
import com.microsoft.azure.functions.annotation.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.time.OffsetDateTime;
import java.util.*;

public class StockUpdateFunction {

  private static final ObjectMapper M = new ObjectMapper();
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  @FunctionName("stock-update")
  public HttpResponseMessage run(
      @HttpTrigger(name="req", methods={HttpMethod.POST}, authLevel=AuthorizationLevel.ANONYMOUS)
      HttpRequestMessage<Optional<String>> request,
      final ExecutionContext ctx) {
    try {
      String body = request.getBody().orElse("");
      if (body.isBlank()) return bad(request, "Body vacío");

      StockUpdateRequest in = M.readValue(body, StockUpdateRequest.class);
      if (in.productoId == null || in.bodegaId == null || in.stock == null) {
        return bad(request, "Faltan campos: productoId, bodegaId, stock");
      }

      String endpoint = must("EVENT_GRID_TOPIC_ENDPOINT");
      String key      = must("EVENT_GRID_ACCESS_KEY");

      String correlationId = (in.correlationId!=null && !in.correlationId.isBlank())
        ? in.correlationId : UUID.randomUUID().toString();

      // data
      ObjectNode data = M.createObjectNode();
      data.put("productoId", in.productoId);
      data.put("bodegaId", in.bodegaId);
      data.put("stock", in.stock);
      data.put("operation", "UPDATE");
      data.put("correlationId", correlationId);
      data.put("requestedAt", OffsetDateTime.now().toString());

      // evento (array)
      ObjectNode evt = M.createObjectNode();
      evt.put("id", correlationId);
      evt.put("eventType", "com.inventario.stock.update.request");
      evt.put("subject", "/stock/update/" + in.productoId + "/" + in.bodegaId);
      evt.put("eventTime", OffsetDateTime.now().toString());
      evt.set("data", data);
      evt.put("dataVersion", "1.0");

      String jsonArray = M.writeValueAsString(List.of(evt));

      HttpRequest httpReq = HttpRequest.newBuilder()
          .uri(URI.create(endpoint))
          .header("Content-Type", "application/json")
          .header("aeg-sas-key", key)
          .POST(HttpRequest.BodyPublishers.ofString(jsonArray))
          .build();

      HttpResponse<String> resp = HTTP.send(httpReq, HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
        ctx.getLogger().severe("Event Grid error " + resp.statusCode() + ": " + resp.body());
        return request.createResponseBuilder(HttpStatus.BAD_GATEWAY)
          .body(Map.of("error","Event Grid "+resp.statusCode(),"body",resp.body())).build();
      }

      return request.createResponseBuilder(HttpStatus.ACCEPTED)
        .header("Content-Type","application/json")
        .body(Map.of("status","published",
                     "type","com.inventario.stock.update.request",
                     "subject","/stock/update/"+in.productoId+"/"+in.bodegaId,
                     "correlationId",correlationId))
        .build();

    } catch (Exception e) {
      ctx.getLogger().severe("Error update producer: "+e.getMessage());
      return request.createResponseBuilder(HttpStatus.INTERNAL_SERVER_ERROR)
        .body(Map.of("error", e.getMessage())).build();
    }
  }

  private static String must(String k) {
    String v = System.getenv(k);
    if (v==null || v.isBlank()) throw new IllegalStateException("Falta var entorno: "+k);
    return v;
  }
  private static HttpResponseMessage bad(HttpRequestMessage<?> req, String msg){
    return req.createResponseBuilder(HttpStatus.BAD_REQUEST)
      .header("Content-Type","application/json")
      .body(Map.of("error",msg)).build();
  }
}
