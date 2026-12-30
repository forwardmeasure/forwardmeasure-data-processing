package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import com.forwardmeasure.dataprocessing.connectors.sinks.http.BearerTokens;
import com.forwardmeasure.dataprocessing.connectors.sinks.http.ClientCredentialsTokens;
import com.forwardmeasure.itineris.controlplane.api.model.Graph;
import com.forwardmeasure.itineris.controlplane.api.model.GraphCreate;
import com.forwardmeasure.itineris.controlplane.api.model.GraphState;
import com.forwardmeasure.itineris.controlplane.client.api.GraphsApi;
import com.forwardmeasure.itineris.gremlin.api.model.GraphSchemaApplied;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinRequest;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinResponse;
import com.forwardmeasure.itineris.gremlin.client.api.GraphSchemaApi;
import com.forwardmeasure.itineris.gremlin.client.api.GremlinApi;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes a batch of FollowTheMoney entities into an Itineris graph with one Gremlin request ({@link
 * GremlinBatch}), through Itineris's generated Gremlin and control-plane clients.
 *
 * <p>Before its first write, a writer makes sure the graph exists and is READY (created through the
 * control plane when absent, waited for while it is provisioned) and has the sink's schema ({@link
 * FtmGraphSchema}). Until that succeeds every batch's records get the classified outcome of the
 * failed step, so the engine's retry policy governs it like any write.
 *
 * <p>Per record: a record that is not a writable FtM entity is PERMANENT with the reason of {@link
 * FtmGraphElements} (to the step's error output, with its document); every other record of the
 * batch shares the one request's outcome ({@link ItinerisAnswers}). An answer of 200 means Itineris
 * committed the request's transaction.
 */
public final class ItinerisGraphWriter implements SinkWriter {

  private static final Logger LOG = LoggerFactory.getLogger(ItinerisGraphWriter.class);

  /** How often a graph Itineris is still provisioning is looked at again. */
  private static final Duration PROVISIONING_POLL = Duration.ofMillis(500);

  /** The serializable recipe, holding only configuration and secret references. */
  static final class Factory implements SinkWriterFactory {
    private static final long serialVersionUID = 1L;
    private final String sinkName;
    private final String baseUrl;
    private final String graph;
    private final String tokenRef;
    private final com.forwardmeasure.dataprocessing.connectors.sinks.http.ClientCredentials
        clientCredentials;
    private final String caRef;
    private final Duration requestTimeout;

    Factory(
        String sinkName,
        String baseUrl,
        String graph,
        String tokenRef,
        com.forwardmeasure.dataprocessing.connectors.sinks.http.ClientCredentials clientCredentials,
        String caRef,
        Duration requestTimeout) {
      this.sinkName = sinkName;
      this.baseUrl = baseUrl;
      this.graph = graph;
      this.tokenRef = tokenRef;
      this.clientCredentials = clientCredentials;
      this.caRef = caRef;
      this.requestTimeout = requestTimeout;
    }

    @Override
    public SinkWriter open(SecretResolver secrets) {
      if ((tokenRef != null || clientCredentials != null || caRef != null) && secrets == null) {
        throw new IllegalStateException(
            "Sink '" + sinkName + "': no SecretResolver to resolve the Itineris secrets");
      }
      if (tokenRef != null) {
        // Fails the worker's setup at once when the token cannot be resolved at all; it is then
        // resolved again for every request, so a rotated token is picked up.
        secrets.resolve(new SecretRef(tokenRef));
      }
      String ca = caRef == null ? null : secrets.resolve(new SecretRef(caRef));
      CloseableHttpClient http = ItinerisHttp.client(ca);
      BearerTokens tokens;
      if (clientCredentials != null) {
        tokens = clientCredentials.tokens(http, secrets);
      } else {
        tokens = tokenRef == null ? null : () -> secrets.resolve(new SecretRef(tokenRef));
      }
      return new ItinerisGraphWriter(
          sinkName, baseUrl, graph, tokens, requestTimeout, http, FtmModel.pinned());
    }
  }

  private final String sinkName;
  private final String baseUrl;
  private final String graph;
  private final BearerTokens tokens;
  private final Duration requestTimeout;
  private final CloseableHttpClient http;
  private final FtmGraphElements elements;
  private final Object readyLock = new Object();
  private volatile boolean ready;

  ItinerisGraphWriter(
      String sinkName,
      String baseUrl,
      String graph,
      BearerTokens tokens,
      Duration requestTimeout,
      CloseableHttpClient http,
      FtmModel model) {
    this.sinkName = sinkName;
    this.baseUrl = baseUrl;
    this.graph = graph;
    this.tokens = tokens;
    this.requestTimeout = requestTimeout;
    this.http = http;
    this.elements = new FtmGraphElements(model);
  }

  @Override
  public BatchResult write(List<SinkRecord> batch)
      throws SinkBatchRefusedException, InterruptedException {
    RecordOutcome[] outcomes = new RecordOutcome[batch.size()];
    List<FtmGraphElements.Element> planned = new ArrayList<>(batch.size());
    List<Integer> positions = new ArrayList<>(batch.size());
    for (int i = 0; i < batch.size(); i++) {
      try {
        planned.add(elements.map(batch.get(i)));
        positions.add(i);
      } catch (FtmGraphElements.RefusedException refused) {
        outcomes[i] = RecordOutcome.permanent(refused.reason(), refused.getMessage());
      }
    }
    if (planned.isEmpty()) {
      return new BatchResult(Arrays.asList(outcomes), Set.of(), Optional.empty());
    }
    // One token for every request of this batch; batches written at once each have their own.
    BatchToken token = batchToken();
    if (token.retry() != null) {
      return fill(outcomes, positions, token.retry());
    }
    Optional<ItinerisAnswers.Retry> notReady = ensureReady(token.value());
    if (notReady.isPresent()) {
      return fill(outcomes, positions, notReady.get());
    }
    GremlinBatch.Query query = GremlinBatch.of(planned);
    Optional<ItinerisAnswers.Retry> failed = send(query, planned.size(), token.value());
    if (failed.isPresent()) {
      return fill(outcomes, positions, failed.get());
    }
    for (int i : positions) {
      outcomes[i] = RecordOutcome.written();
    }
    return new BatchResult(Arrays.asList(outcomes), Set.of(), Optional.empty());
  }

  private Optional<ItinerisAnswers.Retry> send(GremlinBatch.Query query, int entities, String token)
      throws SinkBatchRefusedException {
    UUID correlationId = UUID.randomUUID();
    String what = "the Gremlin write of " + entities + " entities to graph '" + graph + "'";
    Map<String, JsonNode> bindings = new LinkedHashMap<>();
    query.bindings().forEach((name, value) -> bindings.put(name, Graphson.binding(value)));
    GremlinRequest request =
        new GremlinRequest(query.gremlin()).bindings(bindings).timeoutMs(requestTimeout.toMillis());
    GremlinResponse response;
    try {
      response =
          new GremlinApi(gremlinClient(token)).evaluateGremlin(graph, request, correlationId);
    } catch (com.forwardmeasure.itineris.gremlin.client.ApiException ex) {
      return retryOrRefuse(what, correlationId, ItinerisAnswers.Failure.of(ex));
    }
    List<JsonNode> data =
        response == null || response.getResult() == null ? null : response.getResult().getData();
    Long count = data != null && data.size() == 1 ? Graphson.wholeNumber(data.get(0)) : null;
    if (count == null || count != 1L) {
      // The transaction committed (200), so the writes are stored; an answer other than the
      // query's single count means the request was not run as written. Writing again is safe.
      throw new SinkBatchRefusedException(
          "malformed_response",
          "Itineris answered "
              + what
              + " (correlation id "
              + correlationId
              + ") with "
              + data
              + " instead of the query's count [1]");
    }
    return Optional.empty();
  }

  /** Makes sure the graph exists, is READY and has the sink's schema; once per writer. */
  private Optional<ItinerisAnswers.Retry> ensureReady(String token)
      throws SinkBatchRefusedException, InterruptedException {
    if (ready) {
      return Optional.empty();
    }
    synchronized (readyLock) {
      if (ready) {
        return Optional.empty();
      }
      UUID correlationId = UUID.randomUUID();
      GraphsApi graphs = new GraphsApi(controlPlaneClient(token));
      Graph g;
      try {
        g = graphs.getGraph(graph, correlationId);
      } catch (com.forwardmeasure.itineris.controlplane.client.ApiException ex) {
        if (ex.getCode() != 404) {
          return retryOrRefuse(
              "the lookup of graph '" + graph + "'", correlationId, ItinerisAnswers.Failure.of(ex));
        }
        try {
          g = graphs.createGraph(new GraphCreate().name(graph), correlationId);
          LOG.info(
              "Sink '{}': created Itineris graph '{}' (correlation id {})",
              sinkName,
              graph,
              correlationId);
        } catch (com.forwardmeasure.itineris.controlplane.client.ApiException create) {
          return retryOrRefuse(
              "the creation of graph '" + graph + "'",
              correlationId,
              ItinerisAnswers.Failure.of(create));
        }
      }
      // Waited for while Itineris provisions it, however long that takes: only a failed or
      // deleted graph, or an interrupt, ends the wait.
      boolean logged = false;
      while (g.getState() == GraphState.PROVISIONING) {
        if (!logged) {
          LOG.info("Sink '{}': waiting for Itineris to provision graph '{}'", sinkName, graph);
          logged = true;
        }
        Thread.sleep(PROVISIONING_POLL.toMillis());
        try {
          g = graphs.getGraph(graph, correlationId);
        } catch (com.forwardmeasure.itineris.controlplane.client.ApiException ex) {
          return retryOrRefuse(
              "the lookup of graph '" + graph + "'", correlationId, ItinerisAnswers.Failure.of(ex));
        }
      }
      if (g.getState() != GraphState.READY) {
        throw new SinkBatchRefusedException(
            "graph_" + g.getState().getValue().toLowerCase(java.util.Locale.ROOT),
            "Itineris graph '"
                + graph
                + "' is "
                + g.getState()
                + (g.getFailure() == null ? "" : ": " + g.getFailure())
                + " (correlation id "
                + correlationId
                + ")");
      }
      try {
        GraphSchemaApplied applied =
            new GraphSchemaApi(gremlinClient(token))
                .applyGraphSchema(graph, FtmGraphSchema.schema(), correlationId);
        if (!applied.getCreatedPropertyKeys().isEmpty()
            || !applied.getCreatedIndexes().isEmpty()
            || !applied.getEnabledIndexes().isEmpty()) {
          LOG.info(
              "Sink '{}': graph '{}' now has property keys {}, indexes {}, and reindexed {}"
                  + " (correlation id {})",
              sinkName,
              graph,
              applied.getCreatedPropertyKeys(),
              applied.getCreatedIndexes(),
              applied.getEnabledIndexes(),
              correlationId);
        }
      } catch (com.forwardmeasure.itineris.gremlin.client.ApiException ex) {
        return retryOrRefuse(
            "the schema of graph '" + graph + "'", correlationId, ItinerisAnswers.Failure.of(ex));
      }
      ready = true;
      return Optional.empty();
    }
  }

  private Optional<ItinerisAnswers.Retry> retryOrRefuse(
      String what, UUID correlationId, ItinerisAnswers.Failure failure)
      throws SinkBatchRefusedException {
    try {
      ItinerisAnswers.Retry retry = ItinerisAnswers.classify(what, correlationId, failure);
      LOG.warn(
          "Sink '{}': {} will be retried: {}",
          sinkName,
          what,
          retry.outcome().detail(),
          failure.failure());
      return Optional.of(retry);
    } catch (SinkBatchRefusedException refused) {
      LOG.error("Sink '{}': {} was refused: {}", sinkName, what, refused.getMessage(), refused);
      throw refused;
    }
  }

  private BatchResult fill(
      RecordOutcome[] outcomes, List<Integer> positions, ItinerisAnswers.Retry retry) {
    for (int i : positions) {
      outcomes[i] = retry.outcome();
    }
    return new BatchResult(Arrays.asList(outcomes), retry.signals(), retry.retryAfter());
  }

  private com.forwardmeasure.itineris.gremlin.client.ApiClient gremlinClient(String token) {
    var client = new com.forwardmeasure.itineris.gremlin.client.ApiClient(http);
    client.setBasePath(baseUrl);
    if (token != null) {
      client.setBearerToken(token);
    }
    return client;
  }

  private com.forwardmeasure.itineris.controlplane.client.ApiClient controlPlaneClient(
      String token) {
    var client = new com.forwardmeasure.itineris.controlplane.client.ApiClient(http);
    client.setBasePath(baseUrl);
    if (token != null) {
      client.setBearerToken(token);
    }
    return client;
  }

  /** A batch's token (null when the sink sends none), or why the batch is retried without one. */
  private record BatchToken(String value, ItinerisAnswers.Retry retry) {}

  /**
   * Gets the batch's token before anything is sent, for every request of the batch: one the
   * identity provider cannot give now retries the batch; one it refuses refuses the batch.
   */
  private BatchToken batchToken() throws SinkBatchRefusedException {
    if (!(tokens instanceof ClientCredentialsTokens)) return new BatchToken(token(), null);
    try {
      return new BatchToken(tokens.token(), null);
    } catch (ClientCredentialsTokens.Unavailable unavailable) {
      if (!unavailable.retryable())
        throw new SinkBatchRefusedException(
            "token_refused",
            "Sink '" + sinkName + "': no Itineris token: " + unavailable.getMessage(),
            unavailable);
      LOG.warn(
          "Sink '{}': no Itineris token yet, the batch is retried: {}",
          sinkName,
          unavailable.getMessage());
      return new BatchToken(
          null,
          new ItinerisAnswers.Retry(
              RecordOutcome.transientFailure("token_unavailable", unavailable.getMessage()),
              Set.of(),
              Optional.empty()));
    }
  }

  private String token() throws SinkBatchRefusedException {
    if (tokens == null) {
      return null;
    }
    String token;
    try {
      token = tokens.token();
    } catch (RuntimeException ex) {
      throw new SinkBatchRefusedException(
          "token_unresolvable",
          "Sink '" + sinkName + "': the Itineris token secret could not be resolved: " + ex,
          ex);
    }
    if (token == null || token.isBlank()) {
      throw new SinkBatchRefusedException(
          "token_unresolvable", "Sink '" + sinkName + "': the Itineris token secret is empty");
    }
    return token.trim();
  }

  @Override
  public void close() {
    try {
      http.close();
    } catch (IOException ex) {
      LOG.warn("Sink '{}': closing the Itineris connection pool failed", sinkName, ex);
    }
  }
}
