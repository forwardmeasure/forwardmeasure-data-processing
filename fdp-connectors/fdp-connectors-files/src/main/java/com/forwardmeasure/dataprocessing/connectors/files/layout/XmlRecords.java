package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.connectors.files.layout.RecordSchema.Field;
import com.forwardmeasure.dataprocessing.connectors.files.layout.RecordSchema.Kind;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.Bom;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.UnknownFields;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackReader;
import java.io.Reader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.xml.XMLConstants;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.Row;

/**
 * Reads an XML file by an {@code xml} layout: each element named by {@code framing.xml} is one
 * record, turned into a typed row by the record's JSON Schema.
 *
 * <ul>
 *   <li>A property is the child element of its name (or {@code xml.name}), or the attribute when
 *       {@code xml.attribute} is true. Names compare by local name; namespaces are not part of a
 *       field's name.
 *   <li>A scalar is the element's text (character data and CDATA, as written) converted as a
 *       delimited value is. An absent element is null; an element written twice is refused ({@code
 *       repeated_element}); an element with child elements where a scalar is expected is refused
 *       ({@code not_a_scalar}).
 *   <li>An array is the repeated elements of its items' name, or, with {@code xml.wrapped}, the
 *       child elements of one wrapper element. An object with properties is a nested row; an object
 *       of string values is a map of its child elements' text.
 *   <li>Elements and attributes the schema does not name follow {@code unknown_fields}: refused
 *       ({@code unknown_element}, {@code unknown_attribute}), dropped, or, at the record's top
 *       level, kept as the element's XML text in the {@code keep_in} map (an unknown element inside
 *       a nested object is then refused, so nothing is lost silently). Namespace declarations are
 *       not attributes.
 * </ul>
 *
 * <p>The file is decoded strictly in the layout's charset, so the XML declaration's encoding is not
 * consulted; DTDs and external entities are refused. A file that is not well-formed XML, or not
 * decodable, fails the run with the position: parsing cannot resume after it. A record's offset is
 * the character offset of its start tag, and its raw text, when refused, is the record element
 * written back from what was parsed.
 */
final class XmlRecords {

  private XmlRecords() {}

  /** One parsed element: local name, namespace, attributes, child elements and text. */
  record Node(
      String name,
      String namespace,
      Map<String, String> attributes,
      List<Node> children,
      StringBuilder text) {

    boolean hasChildren() {
      return !children.isEmpty();
    }

    List<Node> named(String local) {
      List<Node> out = new ArrayList<>();
      for (Node c : children) if (c.name().equals(local)) out.add(c);
      return out;
    }

    /** The element written back as XML text, without namespace declarations. */
    String xml() {
      StringBuilder out = new StringBuilder();
      write(out);
      return out.toString();
    }

    private void write(StringBuilder out) {
      out.append('<').append(name);
      attributes.forEach(
          (k, v) -> out.append(' ').append(k).append("=\"").append(escape(v, true)).append('"'));
      if (children.isEmpty() && text.length() == 0) {
        out.append("/>");
        return;
      }
      out.append('>');
      if (children.isEmpty()) out.append(escape(text.toString(), false));
      for (Node c : children) c.write(out);
      out.append("</").append(name).append('>');
    }

    private static String escape(String s, boolean attribute) {
      StringBuilder b = new StringBuilder(s.length());
      for (char c : s.toCharArray()) {
        switch (c) {
          case '&' -> b.append("&amp;");
          case '<' -> b.append("&lt;");
          case '>' -> b.append("&gt;");
          case '"' -> b.append(attribute ? "&quot;" : "\"");
          default -> b.append(c);
        }
      }
      return b.toString();
    }
  }

  /** A record that does not meet its schema. */
  static final class Refused extends Exception {
    private static final long serialVersionUID = 1L;
    final String reason;
    final String field;

    Refused(String reason, String field, String detail) {
      super(detail, null, false, false);
      this.reason = reason;
      this.field = field;
    }
  }

  /** Reads the whole file with one reader. */
  static final class ReadXmlFn extends DoFn<ReadWithLayout.InputFile, Row> {
    private static final long serialVersionUID = 1L;
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON_TEXT =
        new com.fasterxml.jackson.databind.ObjectMapper();
    private final SourceLayout layout;
    private final Schema outputSchema;

    ReadXmlFn(SourceLayout layout) {
      this.layout = layout;
      this.outputSchema = ReadWithLayout.outputSchema(layout);
    }

    @ProcessElement
    public void process(@Element ReadWithLayout.InputFile file, MultiOutputReceiver out)
        throws IOException {
      try (InputStream in = ReadWithLayout.Columns.openStream(file.spec(), layout)) {
        Reader reader = bomChecked(new InputStreamReader(in, ReadWithLayout.strictDecoder(layout)));
        XMLStreamReader xml = factory().createXMLStreamReader(reader);
        try {
          read(file.spec(), xml, out);
        } finally {
          xml.close();
        }
      } catch (XMLStreamException ex) {
        throw new IllegalStateException(
            "Source "
                + file.spec()
                + " is not well-formed XML"
                + (ex.getLocation() == null
                    ? ""
                    : " at line "
                        + ex.getLocation().getLineNumber()
                        + ", column "
                        + ex.getLocation().getColumnNumber())
                + ": "
                + ex.getMessage()
                + ". Records before that point were read.",
            ex);
      } catch (java.io.UncheckedIOException | IOException ex) {
        throw new IllegalStateException(
            "Source "
                + file.spec()
                + " could not be read as "
                + layout.encoding().charset()
                + ": "
                + ex.getMessage()
                + ". Records before that point were read.",
            ex);
      }
    }

    private Reader bomChecked(Reader reader) throws IOException {
      PushbackReader pushback = new PushbackReader(reader, 1);
      int first = pushback.read();
      if (first == 0xFEFF) {
        if (layout.encoding().bom() == Bom.REFUSE) {
          throw new IOException(
              "the file starts with a byte order mark, and encoding.bom is 'refuse'");
        }
      } else if (first != -1) {
        pushback.unread(first);
      }
      return pushback;
    }

    private void read(String source, XMLStreamReader xml, MultiOutputReceiver out)
        throws XMLStreamException {
      SourceLayout.XmlFraming framing = layout.xml();
      while (xml.hasNext()) {
        int event = xml.next();
        if (event != XMLStreamConstants.START_ELEMENT) continue;
        if (!xml.getLocalName().equals(framing.recordElement())) continue;
        long offset = xml.getLocation().getCharacterOffset();
        Node record = element(xml);
        if (framing.namespace() != null && !framing.namespace().equals(record.namespace())) {
          refuse(
              out,
              source,
              offset,
              "wrong_namespace",
              null,
              "record element is in namespace '"
                  + record.namespace()
                  + "', not '"
                  + framing.namespace()
                  + "'",
              record.xml());
          continue;
        }
        try {
          out.get(ReadWithLayout.RECORDS).output(row(record, source, offset));
        } catch (Refused r) {
          refuse(out, source, offset, r.reason, r.field, r.getMessage(), record.xml());
        }
      }
    }

    private Row row(Node record, String source, long offset) throws Refused {
      RecordSchema schema = layout.record();
      UnknownFields unknown = layout.unknownFields();
      Row.Builder row = Row.withSchema(outputSchema);
      List<Field> fields = schema.fields();
      for (Field f : fields) row.addValue(value(schema, f, record, f.name()));
      Map<String, String> kept = new LinkedHashMap<>();
      unknowns(fields, record, "", unknown.policy(), kept, true);
      if (unknown.policy() == UnknownFields.Policy.KEEP_IN) row.addValue(kept);
      return row.addValue(source).addValue(offset).build();
    }

    /** Refuses, drops or keeps what {@code fields} do not name in {@code node}. */
    private void unknowns(
        List<Field> fields,
        Node node,
        String path,
        UnknownFields.Policy policy,
        Map<String, String> kept,
        boolean topLevel)
        throws Refused {
      if (policy == UnknownFields.Policy.DROP) return;
      java.util.Set<String> elements = new java.util.HashSet<>();
      java.util.Set<String> attributes = new java.util.HashSet<>();
      for (Field f : fields) {
        if (f.xmlAttribute()) attributes.add(f.xmlName());
        else if (f.kind() == Kind.ARRAY && !f.xmlWrapped()) elements.add(f.items().xmlName());
        else elements.add(f.xmlName());
      }
      for (String a : node.attributes().keySet()) {
        if (attributes.contains(a)) continue;
        if (policy == UnknownFields.Policy.KEEP_IN && topLevel) {
          kept.put("@" + a, node.attributes().get(a));
          continue;
        }
        throw new Refused(
            "unknown_attribute", path + "@" + a, "attribute the layout does not name");
      }
      for (Node c : node.children()) {
        if (elements.contains(c.name())) continue;
        if (policy == UnknownFields.Policy.KEEP_IN && topLevel) {
          kept.merge(c.name(), c.xml(), String::concat);
          continue;
        }
        throw new Refused("unknown_element", path + c.name(), "element the layout does not name");
      }
    }

    /** The value of field {@code f} in element {@code parent}. */
    private Object value(RecordSchema schema, Field f, Node parent, String path) throws Refused {
      if (f.xmlAttribute()) {
        return scalar(schema, f, parent.attributes().get(f.xmlName()), path);
      }
      if (f.kind() == Kind.ARRAY && !f.xmlWrapped()) {
        List<Node> items = parent.named(f.items().xmlName());
        if (items.isEmpty()) return absent(f, path);
        return items(schema, f, items, path);
      }
      List<Node> found = parent.named(f.xmlName());
      if (found.isEmpty()) return absent(f, path);
      if (found.size() > 1) {
        throw new Refused(
            "repeated_element",
            path,
            "element '" + f.xmlName() + "' is written " + found.size() + " times");
      }
      Node node = found.get(0);
      return switch (f.kind()) {
        case ARRAY -> {
          List<Node> items = new ArrayList<>();
          String itemName = f.items().xml() != null ? f.items().xmlName() : null;
          for (Node c : node.children()) {
            if (itemName != null && !c.name().equals(itemName)) {
              if (layout.unknownFields().policy() == UnknownFields.Policy.DROP) continue;
              throw new Refused(
                  "unknown_element", path + "." + c.name(), "element the layout does not name");
            }
            items.add(c);
          }
          if (!node.text().toString().isBlank()) {
            throw new Refused("not_a_list", path, "the wrapper element holds text");
          }
          yield items(schema, f, items, path);
        }
        case OBJECT -> object(schema, f.properties(), node, path);
        case STRING_MAP -> map(node, path);
        default -> {
          if (f.json()) yield json(node, path);
          if (node.hasChildren()) {
            throw new Refused(
                "not_a_scalar", path, "element has child elements, a value was expected");
          }
          yield scalar(schema, f, node.text().toString(), path);
        }
      };
    }

    private List<Object> items(RecordSchema schema, Field f, List<Node> nodes, String path)
        throws Refused {
      Field item = f.items();
      List<Object> out = new ArrayList<>(nodes.size());
      for (int i = 0; i < nodes.size(); i++) {
        Node n = nodes.get(i);
        String at = path + "[" + i + "]";
        Object value =
            switch (item.kind()) {
              case OBJECT -> object(schema, item.properties(), n, at);
              case STRING_MAP -> map(n, at);
              default -> {
                if (item.json()) yield json(n, at);
                if (n.hasChildren()) {
                  throw new Refused(
                      "not_a_scalar", at, "item has child elements, a value was expected");
                }
                yield scalar(schema, item, n.text().toString(), at);
              }
            };
        if (value == null) {
          throw new Refused("null_item", at, "a list item has no value");
        }
        out.add(value);
      }
      return out;
    }

    private Row object(RecordSchema schema, List<Field> properties, Node node, String path)
        throws Refused {
      if (!node.text().toString().isBlank()) {
        throw new Refused("not_an_object", path, "the element holds text beside its fields");
      }
      Row.Builder row = Row.withSchema(RecordSchema.rowSchema(properties));
      for (Field p : properties) row.addValue(value(schema, p, node, path + "." + p.name()));
      unknowns(properties, node, path + ".", layout.unknownFields().policy(), null, false);
      return row.build();
    }

    /** An element as JSON text: the object of its child elements, by the rules of {@link #map}. */
    private String json(Node node, String path) throws Refused {
      if (!node.text().toString().isBlank()) {
        throw new Refused("not_an_object", path, "the element holds text beside its fields");
      }
      try {
        return JSON_TEXT.writeValueAsString(map(node, path));
      } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
        throw new IllegalStateException(ex);
      }
    }

    private Map<String, String> map(Node node, String path) throws Refused {
      Map<String, String> out = new LinkedHashMap<>();
      if (!node.attributes().isEmpty()) {
        throw new Refused(
            "unknown_attribute",
            path + "@" + node.attributes().keySet().iterator().next(),
            "a map of element values has no attributes");
      }
      for (Node c : node.children()) {
        if (c.hasChildren()) {
          throw new Refused(
              "not_a_scalar", path + "." + c.name(), "a map value has child elements");
        }
        if (out.put(c.name(), c.text().toString()) != null) {
          throw new Refused(
              "repeated_element",
              path + "." + c.name(),
              "element '" + c.name() + "' is written twice");
        }
      }
      return out;
    }

    private static Object absent(Field f, String path) throws Refused {
      if (f.required() && !f.nullable()) {
        throw new Refused("missing_required", path, "required field has no value");
      }
      return null;
    }

    private static Object scalar(RecordSchema schema, Field f, String raw, String path)
        throws Refused {
      try {
        return schema.convert(f, raw);
      } catch (RecordSchema.Refusal r) {
        throw new Refused(r.reason(), path, r.getMessage());
      }
    }

    private static void refuse(
        MultiOutputReceiver out,
        String source,
        long offset,
        String reason,
        String field,
        String detail,
        String raw) {
      out.get(ReadWithLayout.REFUSED)
          .output(RecordRows.row(new ReaderRefusal(source, offset, reason, field, detail, raw)));
    }
  }

  /** Reads the element the reader is on, to its end tag. */
  static Node element(XMLStreamReader xml) throws XMLStreamException {
    Map<String, String> attributes = new LinkedHashMap<>();
    for (int i = 0; i < xml.getAttributeCount(); i++) {
      attributes.put(xml.getAttributeLocalName(i), xml.getAttributeValue(i));
    }
    String ns = xml.getNamespaceURI();
    Node node =
        new Node(
            xml.getLocalName(),
            ns == null || ns.isEmpty() ? null : ns,
            attributes,
            new ArrayList<>(),
            new StringBuilder());
    while (true) {
      int event = xml.next();
      switch (event) {
        case XMLStreamConstants.START_ELEMENT -> node.children().add(element(xml));
        case XMLStreamConstants.CHARACTERS, XMLStreamConstants.CDATA, XMLStreamConstants.SPACE -> {
          if (node.children().isEmpty() || !xml.isWhiteSpace()) node.text().append(xml.getText());
        }
        case XMLStreamConstants.END_ELEMENT -> {
          if (node.hasChildren() && node.text().toString().isBlank()) node.text().setLength(0);
          return node;
        }
        default -> {} // comments and processing instructions carry no record content
      }
    }
  }

  /** A StAX factory that refuses DTDs and external entities. */
  static XMLInputFactory factory() {
    XMLInputFactory f = XMLInputFactory.newFactory();
    f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
    f.setProperty(XMLInputFactory.IS_COALESCING, true);
    try {
      f.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    } catch (IllegalArgumentException notSupported) {
      // SUPPORT_DTD false already refuses every DTD
    }
    return f;
  }
}
