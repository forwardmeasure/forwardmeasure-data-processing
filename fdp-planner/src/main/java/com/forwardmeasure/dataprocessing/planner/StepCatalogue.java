package com.forwardmeasure.dataprocessing.planner;

import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.RefusedRecordRow;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldType;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RecordContracts;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;

/**
 * The declarative steps a planner knows for a tenant (design 3).
 *
 * <p>The runner plans with the full steps (fdp-compiler's {@code DeclarativeSteps}): every output
 * is inferred from the step's layouts, queries and the FollowTheMoney model, so a mistake refuses
 * the run before any record is read. The launchers plan with {@link #byName()}: the step types are
 * known, their outputs are not inferred, because inference needs Beam SQL, which the launcher
 * services do not carry.
 */
@FunctionalInterface
public interface StepCatalogue {

  /** {@code base} with the declarative steps, as the planner sees them for {@code tenant}. */
  BindingCatalogue register(BindingCatalogue base, String tenant);

  /**
   * The declarative step types, known by name only. The descriptors are the steps' own; fdp-it's
   * {@code DeclarativeStepsTest} checks that they stay equal.
   */
  List<BindingDescriptor> DESCRIPTORS =
      List.of(
          new BindingDescriptor(
              StepTypes.READ_WITH_LAYOUT,
              "fdp.files.layout.read",
              "1.0.0",
              true,
              false,
              true,
              "sdk"),
          new BindingDescriptor("Sql", "beam-yaml.sql", "1.0.0", false, false, true, "sdk"),
          new BindingDescriptor(
              StepTypes.CONFORM_TO_LAYOUT,
              "fdp.layout.conform",
              "1.0.0",
              false,
              false,
              true,
              "sdk"),
          new BindingDescriptor(
              StepTypes.ENTITY_MAPPING, "fdp.entity.mapping", "1.0.0", false, false, true, "sdk"),
          new BindingDescriptor(
              StepTypes.SCREENING_DOCUMENTS,
              "fdp.screening.documents",
              "1.0.0",
              false,
              false,
              true,
              "sdk"),
          new BindingDescriptor(
              StepTypes.REFUSED_RECORDS,
              "fdp.refused.records",
              "1.0.0",
              false,
              false,
              false,
              "sdk"),
          new BindingDescriptor(
              StepTypes.WRITE_WITH_CONSTRAINTS,
              "fdp.sink.write-with-constraints",
              "1.0.0",
              false,
              true,
              true,
              "sdk"));

  /**
   * The declarative steps by name only, for planning without Beam SQL.
   *
   * <p>{@code ReadWithLayout} reads a file, so its outputs are bounded. Without this the planner
   * would treat it as any source whose config it does not know, which is unbounded, and a plan that
   * only reads files would look unrunnable on Spark (RUNNER_001): the launcher could then never
   * choose Spark. Its row schema is not inferred here, as for every step known by name.
   */
  static StepCatalogue byName() {
    return (base, tenant) -> {
      BindingCatalogue out = base;
      for (BindingDescriptor d : DESCRIPTORS) {
        if (BackendRule.READ_WITH_LAYOUT.equals(d.yamlType())) out = out.with(d, BOUNDED_BY_NAME);
        else if (REFUSED_RECORDS.equals(d.yamlType())) out = out.with(d, REFUSED_RECORDS_BY_NAME);
        else out = out.with(d);
      }
      return out;
    };
  }

  String REFUSED_RECORDS = StepTypes.REFUSED_RECORDS;

  /**
   * A by-name {@code RefusedRecords}: any number of refused outputs in, one refused record per
   * refusal out (fdp-it's {@code DeclarativeStepsTest} checks the fields are the step's own),
   * unbounded when any input is.
   */
  OutputInference REFUSED_RECORDS_BY_NAME =
      context -> {
        if (context.inputs().isEmpty())
          throw new IllegalArgumentException(
              "RefusedRecords takes the refused outputs to report, each named for its step");
        Boundedness boundedness =
            context.inputs().values().stream()
                    .anyMatch(input -> input.boundedness() == Boundedness.UNBOUNDED)
                ? Boundedness.UNBOUNDED
                : Boundedness.BOUNDED;
        RowContract refused = RecordContracts.of(RefusedRecordRow.class);
        return Map.of(
            OutputRef.MAIN,
            new CollectionContract(
                refused, boundedness, context.inputs().values().iterator().next().window()));
      };

  /** A by-name file read: bounded outputs, the main one and any declared error output. */
  OutputInference BOUNDED_BY_NAME =
      context -> {
        CollectionContract bounded =
            new CollectionContract(
                new RowContract(
                    List.of(
                        FieldContract.of("key", FieldType.STRING, true),
                        FieldContract.of("value", FieldType.STRING, false))),
                Boundedness.BOUNDED,
                context.windowing());
        Map<String, CollectionContract> out = new LinkedHashMap<>();
        out.put(OutputRef.MAIN, bounded);
        if (context.errorOutput() != null) out.put(context.errorOutput(), bounded);
        return out;
      };
}
