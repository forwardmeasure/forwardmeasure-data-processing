package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.forwardmeasure.itineris.gremlin.api.model.GraphCompositeIndex;
import com.forwardmeasure.itineris.gremlin.api.model.GraphPropertyKey;
import com.forwardmeasure.itineris.gremlin.api.model.GraphSchema;
import java.util.ArrayList;
import java.util.List;

/**
 * The property keys and composite indexes the sink's graph must have, applied through Itineris's
 * schema API before the first write (Itineris creates only what the graph lacks).
 *
 * <ul>
 *   <li>Every property the sink writes is declared, with its type: Itineris remembers the property
 *       names it has found, never those it has not, so an undeclared name costs a storage read on
 *       every element read (Nexograph, 2026-11-21).
 *   <li>{@value #VERTEX_BY_ELEMENT_KEY} is a <em>unique</em> index: two writers creating the same
 *       vertex at once (an entity's vertex and a placeholder for it, written by two edges of two
 *       batches) take a lock on the key, and the second transaction is refused with {@code 409
 *       transaction-conflict} instead of storing a second vertex; the sink then writes the batch
 *       again, and its merge finds the vertex. Every {@code mergeV} and every edge end lookup reads
 *       this index.
 *   <li>{@value #EDGE_BY_ELEMENT_KEY} answers the check that an edge stored under a key still has
 *       its label and ends; {@value #EDGE_BY_FTM_ID} finds an entity's stored edges, so those a
 *       rewrite no longer has are removed. (Itineris refuses a unique edge index.)
 * </ul>
 */
final class FtmGraphSchema {

  static final String VERTEX_BY_ELEMENT_KEY = "ftm_vertex_by_element_key";
  static final String EDGE_BY_ELEMENT_KEY = "ftm_edge_by_element_key";
  static final String EDGE_BY_FTM_ID = "ftm_edge_by_ftm_id";

  private FtmGraphSchema() {}

  static GraphSchema schema() {
    List<GraphPropertyKey> keys = new ArrayList<>();
    for (String name : FtmGraphElements.TEXT_PROPERTIES) {
      keys.add(
          new GraphPropertyKey(
              name, GraphPropertyKey.DataTypeEnum.STRING, GraphPropertyKey.CardinalityEnum.SINGLE));
    }
    keys.add(
        new GraphPropertyKey(
            FtmGraphElements.PLACEHOLDER,
            GraphPropertyKey.DataTypeEnum.BOOLEAN,
            GraphPropertyKey.CardinalityEnum.SINGLE));
    return new GraphSchema(
        keys,
        List.of(
            new GraphCompositeIndex(
                VERTEX_BY_ELEMENT_KEY,
                GraphCompositeIndex.ElementEnum.VERTEX,
                List.of(FtmGraphElements.ELEMENT_KEY),
                true),
            new GraphCompositeIndex(
                EDGE_BY_ELEMENT_KEY,
                GraphCompositeIndex.ElementEnum.EDGE,
                List.of(FtmGraphElements.ELEMENT_KEY),
                false),
            new GraphCompositeIndex(
                EDGE_BY_FTM_ID,
                GraphCompositeIndex.ElementEnum.EDGE,
                List.of(FtmGraphElements.FTM_ID),
                false)));
  }
}
