package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.Delimited;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.Terminator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/** Finding delimited records in bytes, and splitting a record into its fields. */
final class DelimitedRecords {
  private DelimitedRecords() {}

  private static final int LF = '\n';
  private static final int CR = '\r';

  /**
   * One record's bytes, without its terminator, and the offset of its first byte; {@code
   * terminated} is false for the last bytes of a file that no terminator ends.
   */
  record RawRecord(long offset, byte[] bytes, boolean terminatorMissingCr, boolean terminated) {}

  /** One field's text, and whether it was quoted. */
  record RawField(String value, boolean quoted) {}

  /**
   * Reads records from a stream positioned at a known offset. With quoting and {@code
   * multi_line_records}, a terminator inside quotes belongs to the field; otherwise every line feed
   * ends a record.
   */
  static final class Scanner {
    private final InputStream in;
    private final Terminator terminator;
    private final int quote;
    private long position;
    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(1024);
    private final byte[] chunk = new byte[1 << 16];
    private int chunkPos;
    private int chunkLimit;

    private int read() throws IOException {
      if (chunkPos == chunkLimit) {
        int n;
        do {
          n = in.read(chunk, 0, chunk.length);
        } while (n == 0);
        if (n < 0) return -1;
        chunkPos = 0;
        chunkLimit = n;
      }
      return chunk[chunkPos++] & 0xFF;
    }

    Scanner(InputStream in, long position, Delimited delimited) {
      this.in = in;
      this.position = position;
      this.terminator = delimited.terminator();
      this.quote = delimited.multiLineRecords() ? delimited.quote() : -1;
    }

    long position() {
      return position;
    }

    /** Skips to the first byte after the next line feed (the start of the next record). */
    void skipPastNextLineFeed() throws IOException {
      int b;
      while ((b = read()) != -1) {
        position++;
        if (b == LF) return;
      }
    }

    /** The next record, or null at the end of the stream. */
    RawRecord next() throws IOException {
      long start = position;
      buffer.reset();
      boolean inQuotes = false;
      int b;
      boolean any = false;
      while ((b = read()) != -1) {
        position++;
        any = true;
        if (quote >= 0 && b == quote) inQuotes = !inQuotes;
        if (b == LF && !inQuotes) return finish(start, true);
        buffer.write(b);
      }
      return any ? finish(start, false) : null;
    }

    private RawRecord finish(long start, boolean terminated) {
      byte[] bytes = buffer.toByteArray();
      boolean endsWithCr = bytes.length > 0 && bytes[bytes.length - 1] == CR;
      boolean missingCr = false;
      if (terminated) {
        switch (terminator) {
          case LF -> {}
          case ANY -> {
            if (endsWithCr) bytes = java.util.Arrays.copyOf(bytes, bytes.length - 1);
          }
          case CRLF -> {
            if (endsWithCr) bytes = java.util.Arrays.copyOf(bytes, bytes.length - 1);
            else missingCr = true;
          }
        }
      }
      return new RawRecord(start, bytes, missingCr, terminated);
    }
  }

  /** A record whose quoting is not well formed. */
  static final class MalformedQuote extends Exception {
    private static final long serialVersionUID = 1L;

    MalformedQuote(String message) {
      super(message, null, false, false);
    }
  }

  /** Splits one decoded record into fields, by the delimiter and (when set) RFC 4180 quoting. */
  /** True when the last field is empty and unquoted: the record ended with the delimiter. */
  static boolean endsWithEmptyField(List<RawField> fields) {
    if (fields.size() < 2) return false;
    RawField last = fields.get(fields.size() - 1);
    return !last.quoted() && last.value().isEmpty();
  }

  static List<RawField> split(String record, Delimited delimited) throws MalformedQuote {
    String delimiter = delimited.fieldDelimiter();
    List<RawField> fields = new ArrayList<>();
    if (delimited.quote() == null) {
      int from = 0;
      while (true) {
        int at = record.indexOf(delimiter, from);
        if (at < 0) {
          fields.add(new RawField(record.substring(from), false));
          return fields;
        }
        fields.add(new RawField(record.substring(from, at), false));
        from = at + delimiter.length();
      }
    }
    char quote = delimited.quote();
    int i = 0;
    int length = record.length();
    while (true) {
      if (i < length && record.charAt(i) == quote) {
        StringBuilder value = new StringBuilder();
        i++;
        boolean closed = false;
        while (i < length) {
          char c = record.charAt(i);
          if (c == quote) {
            if (i + 1 < length && record.charAt(i + 1) == quote) {
              value.append(quote);
              i += 2;
            } else {
              closed = true;
              i++;
              break;
            }
          } else {
            value.append(c);
            i++;
          }
        }
        if (!closed) throw new MalformedQuote("a quoted field is not closed");
        fields.add(new RawField(value.toString(), true));
        if (i == length) return fields;
        if (!record.startsWith(delimiter, i)) {
          throw new MalformedQuote("text follows a closing quote at character " + i);
        }
        i += delimiter.length();
      } else {
        int at = record.indexOf(delimiter, i);
        String value = at < 0 ? record.substring(i) : record.substring(i, at);
        if (value.indexOf(quote) >= 0) {
          throw new MalformedQuote("a quote appears inside an unquoted field");
        }
        fields.add(new RawField(value, false));
        if (at < 0) return fields;
        i = at + delimiter.length();
      }
    }
  }

  /** Applies the layout's trim rule. */
  static String trim(String value, SourceLayout.Trim trim) {
    return switch (trim) {
      case NONE -> value;
      case BOTH -> value.strip();
      case LEADING -> value.stripLeading();
      case TRAILING -> value.stripTrailing();
    };
  }
}
