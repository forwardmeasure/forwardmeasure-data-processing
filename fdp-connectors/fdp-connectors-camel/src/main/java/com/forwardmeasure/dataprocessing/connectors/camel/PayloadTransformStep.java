package com.forwardmeasure.dataprocessing.connectors.camel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.io.StringReader;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import javax.xml.XMLConstants;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.stream.StreamResult;
import javax.xml.transform.stream.StreamSource;
import net.thisptr.jackson.jq.BuiltinFunctionLoader;
import net.thisptr.jackson.jq.JsonQuery;
import net.thisptr.jackson.jq.Scope;
import net.thisptr.jackson.jq.Versions;

/**
 * Pure-Java payload transformation step executed before ({@code pre_steps}) or after ({@code
 * post_steps}) a Camel endpoint inside {@link FdpCamelBindings}.
 *
 * <ul>
 *   <li>{@code jq}: JSON transform via {@code jackson-jq} (jq 1.7 builtins).
 *   <li>{@code xslt}: XML transform via Saxon-HE (XSLT 3.0) with strict XXE / external-resource
 *       protections enabled.
 * </ul>
 */
public record PayloadTransformStep(String type, String program) implements Serializable {

  public PayloadTransformStep {
    if (type == null || type.isBlank()) {
      throw new IllegalArgumentException("Camel step requires non-blank 'type' (jq or xslt)");
    }
    type = type.trim().toLowerCase(Locale.ROOT);
    if (!"jq".equals(type) && !"xslt".equals(type)) {
      throw new IllegalArgumentException(
          "Unsupported Camel payload step type '" + type + "' (supported: jq, xslt)");
    }
    if (program == null || program.isBlank()) {
      throw new IllegalArgumentException(
          "Camel '" + type + "' step requires non-blank 'expression' or 'stylesheet'");
    }
  }

  /** Parses and compiles-checks a list of YAML step objects fail-fast during pipeline compile. */
  public static List<PayloadTransformStep> parseAndValidate(JsonNode stepsNode) {
    if (stepsNode == null || stepsNode.isMissingNode() || stepsNode.isNull()) {
      return List.of();
    }
    if (!stepsNode.isArray()) {
      throw new IllegalArgumentException("Camel pre_steps/post_steps must be a YAML list");
    }
    List<PayloadTransformStep> steps = new ArrayList<>();
    for (JsonNode n : stepsNode) {
      String type = n.path("type").asText("").trim().toLowerCase(Locale.ROOT);
      String program =
          "xslt".equals(type)
              ? n.path("stylesheet").asText(n.path("expression").asText(""))
              : n.path("expression").asText("");
      PayloadTransformStep step = new PayloadTransformStep(type, program);
      step.validate();
      steps.add(step);
    }
    return List.copyOf(steps);
  }

  public void validate() {
    if ("jq".equals(type)) {
      try {
        JsonQuery.compile(program, Versions.JQ_1_7);
      } catch (Exception ex) {
        throw new IllegalArgumentException("Invalid jq expression: " + ex.getMessage(), ex);
      }
    } else {
      try {
        secureSaxonFactory().newTemplates(new StreamSource(new StringReader(program)));
      } catch (Exception ex) {
        throw new IllegalArgumentException("Invalid XSLT stylesheet: " + ex.getMessage(), ex);
      }
    }
  }

  public static String applyAll(String payload, List<PayloadTransformStep> steps) {
    String current = payload;
    for (PayloadTransformStep step : steps) {
      current = step.apply(current);
    }
    return current;
  }

  public String apply(String payload) {
    if ("jq".equals(type)) {
      try {
        ObjectMapper mapper = new ObjectMapper();
        JsonNode input = mapper.readTree(payload);
        Scope root = Scope.newEmptyScope();
        BuiltinFunctionLoader.getInstance().loadFunctions(Versions.JQ_1_7, root);
        JsonQuery query = JsonQuery.compile(program, Versions.JQ_1_7);
        List<JsonNode> results = new ArrayList<>();
        query.apply(root, input, results::add);
        if (results.isEmpty()) {
          throw new IllegalArgumentException("jq expression produced no output");
        }
        return results.size() == 1
            ? mapper.writeValueAsString(results.get(0))
            : mapper.writeValueAsString(results);
      } catch (RuntimeException ex) {
        throw ex;
      } catch (Exception ex) {
        throw new IllegalArgumentException("jq transform failed: " + ex.getMessage(), ex);
      }
    }
    try {
      Transformer transformer =
          secureSaxonFactory().newTransformer(new StreamSource(new StringReader(program)));
      StringWriter writer = new StringWriter();
      transformer.transform(
          new StreamSource(new StringReader(payload)), new StreamResult(writer));
      return writer.toString();
    } catch (Exception ex) {
      throw new IllegalArgumentException("XSLT transform failed: " + ex.getMessage(), ex);
    }
  }

  private static TransformerFactory secureSaxonFactory() throws Exception {
    TransformerFactory factory = new net.sf.saxon.TransformerFactoryImpl();
    factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
    return factory;
  }
}
