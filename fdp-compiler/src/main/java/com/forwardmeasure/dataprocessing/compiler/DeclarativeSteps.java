package com.forwardmeasure.dataprocessing.compiler;

import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayoutBinding;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraintsBinding;
import com.forwardmeasure.dataprocessing.planner.StepCatalogue;
import com.forwardmeasure.dataprocessing.transforms.ConformToLayout;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMapping;
import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import com.forwardmeasure.dataprocessing.transforms.screening.ScreeningDocuments;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.FunctionPacks;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlBindings;

/**
 * The declarative steps (design 3): {@code ReadWithLayout}, {@code Sql}, {@code ConformToLayout},
 * {@code EntityMapping}, {@code ScreeningDocuments}, {@code RefusedRecords} and (planning only; its
 * runtime binding needs the secrets) {@code WriteWithConstraints}, bound to one tenant's locations,
 * the function packs on the class path, and where the tenant's input files may be.
 *
 * <p>The planner and the runtime build them the same way, so a pipeline runs exactly as it was
 * planned: the planner infers every output from the same layouts and queries the runtime applies.
 */
public record DeclarativeSteps(
    Locations locations, FunctionPacks packs, ReadWithLayoutBinding.InputPolicy inputs)
    implements StepCatalogue {

  /**
   * Comma-separated {@code gs://} or {@code s3://} prefixes, each ending in '/'; may hold {tenant}.
   */
  public static final String INPUT_PREFIXES_VARIABLE = "FDP_INPUT_PREFIXES";

  /** None: no locations, the packs on the class path, no object-store inputs. */
  public static DeclarativeSteps none() {
    return new DeclarativeSteps(
        Locations.none(), PackLoader.load(), new ReadWithLayoutBinding.InputPolicy(List.of()));
  }

  /**
   * From the deployment: {@value Locations#ENVIRONMENT_VARIABLE} and {@value
   * #INPUT_PREFIXES_VARIABLE}.
   */
  public static DeclarativeSteps fromEnvironment() {
    String prefixes = System.getenv(INPUT_PREFIXES_VARIABLE);
    List<String> list =
        prefixes == null || prefixes.isBlank()
            ? List.of()
            : Arrays.stream(prefixes.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    return new DeclarativeSteps(
        Locations.fromEnvironment(),
        PackLoader.load(),
        new ReadWithLayoutBinding.InputPolicy(list));
  }

  /** {@code base} with the declarative steps, as the planner sees them for {@code tenant}. */
  @Override
  public BindingCatalogue register(BindingCatalogue base, String tenant) {
    Locations.ForTenant forTenant = locations.forTenant(tenant);
    BindingCatalogue catalogue = SqlBindings.register(base, packs);
    catalogue =
        catalogue.with(
            ReadWithLayoutBinding.DESCRIPTOR, ReadWithLayoutBinding.inference(forTenant, inputs));
    catalogue = catalogue.with(ConformToLayout.DESCRIPTOR, ConformToLayout.inference(forTenant));
    catalogue = catalogue.with(EntityMapping.DESCRIPTOR, EntityMapping.inference(packs, forTenant));
    catalogue =
        catalogue.with(ScreeningDocuments.DESCRIPTOR, ScreeningDocuments.inference(forTenant));
    catalogue =
        catalogue.with(
            com.forwardmeasure.dataprocessing.transforms.RefusedRecords.DESCRIPTOR,
            com.forwardmeasure.dataprocessing.transforms.RefusedRecords.inference());
    return catalogue.with(
        WriteWithConstraintsBinding.DESCRIPTOR,
        WriteWithConstraintsBinding.inference(WriteWithConstraintsBinding.standardKinds()));
  }

  /** The runtime bindings for {@code tenant}, keyed by YAML type. */
  public Map<String, NodeBinding> bindings(String tenant) {
    Locations.ForTenant forTenant = locations.forTenant(tenant);
    Map<String, NodeBinding> out = new LinkedHashMap<>();
    out.put(ReadWithLayoutBinding.YAML_TYPE, ReadWithLayoutBinding.binding(forTenant, inputs));
    out.put(SqlBindings.YAML_TYPE, SqlBindings.binding(packs));
    out.put(ConformToLayout.YAML_TYPE, ConformToLayout.binding(forTenant));
    out.put(EntityMapping.YAML_TYPE, EntityMapping.binding(packs, forTenant));
    out.put(ScreeningDocuments.YAML_TYPE, ScreeningDocuments.binding(forTenant));
    out.put(
        com.forwardmeasure.dataprocessing.transforms.RefusedRecords.YAML_TYPE,
        com.forwardmeasure.dataprocessing.transforms.RefusedRecords.binding());
    return out;
  }
}
