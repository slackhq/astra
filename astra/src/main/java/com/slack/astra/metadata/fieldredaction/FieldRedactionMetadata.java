package com.slack.astra.metadata.fieldredaction;

import static com.google.common.base.Preconditions.checkArgument;

import com.slack.astra.metadata.core.AstraMetadata;
import java.math.BigDecimal;
import java.util.Map;

/**
 * Metadata for a field redaction with a timerange for redaction. If matchFields is non-empty, the
 * redaction only applies to documents where every entry equals the document's value for that key.
 */
public class FieldRedactionMetadata extends AstraMetadata {

  public final String fieldName;
  public final long startTimeEpochMs;
  public final long endTimeEpochMs;
  public final Map<String, String> matchFields;

  public FieldRedactionMetadata(
      String name, String fieldName, long startTimeEpochMs, long endTimeEpochMs) {
    this(name, fieldName, startTimeEpochMs, endTimeEpochMs, Map.of());
  }

  public FieldRedactionMetadata(
      String name,
      String fieldName,
      long startTimeEpochMs,
      long endTimeEpochMs,
      Map<String, String> matchFields) {
    super(name);
    checkArgument(fieldName != null && !fieldName.isEmpty(), "field name cannot be null");
    checkArgument(startTimeEpochMs > 0, "startTimeEpochMs must be greater than 0");
    checkArgument(
        endTimeEpochMs > startTimeEpochMs,
        "endTimeEpochMs must be greater than the startTimeEpochMs");
    this.fieldName = fieldName;
    this.startTimeEpochMs = startTimeEpochMs;
    this.endTimeEpochMs = endTimeEpochMs;
    if (matchFields != null) {
      matchFields.forEach((key, value) ->
          checkArgument(
              key != null && !key.isBlank() && value != null && !value.isBlank(),
              "matchFields keys and values cannot be blank"));
    }
    this.matchFields = matchFields == null ? Map.of() : Map.copyOf(matchFields);
  }

  public String getFieldName() {
    return fieldName;
  }

  public long getStartTimeEpochMs() {
    return startTimeEpochMs;
  }

  public long getEndTimeEpochMs() {
    return endTimeEpochMs;
  }

  public Map<String, String> getMatchFields() {
    return matchFields;
  }

  public boolean inRedactionTimerange(long logTimestamp) {
    return startTimeEpochMs <= logTimestamp && endTimeEpochMs >= logTimestamp;
  }

  /**
   * Returns true if every matchFields entry equals the document's _source value for that key.
   * Numeric values compare numerically (so "200" matches 200.0), other values by their string form.
   * A missing key never matches.
   */
  public boolean matchesFields(Map<String, Object> source) {
    for (Map.Entry<String, String> entry : matchFields.entrySet()) {
      Object value = source.get(entry.getKey());
      if (value == null || !valueMatches(entry.getValue(), value)) {
        return false;
      }
    }
    return true;
  }

  private static boolean valueMatches(String expected, Object value) {
    if (value instanceof Number) {
      try {
        return new BigDecimal(expected).compareTo(new BigDecimal(value.toString())) == 0;
      } catch (NumberFormatException e) {
        // non-numeric expected value, or NaN/Infinity; fall back to string comparison
      }
    }
    return expected.equals(String.valueOf(value));
  }

  @Override
  public String toString() {
    return "RedactedFieldMetadata{"
        + "name='"
        + name
        + '\''
        + ", fieldName='"
        + fieldName
        + '\''
        + ", startTimeEpochMs="
        + startTimeEpochMs
        + ", endTimeEpochMs="
        + endTimeEpochMs
        + ", matchFields="
        + matchFields
        + "}";
  }
}
