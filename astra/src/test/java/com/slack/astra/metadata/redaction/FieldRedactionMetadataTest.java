package com.slack.astra.metadata.redaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.slack.astra.metadata.fieldredaction.FieldRedactionMetadata;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class FieldRedactionMetadataTest {

  @Test
  public void testFieldRedactionMetadata() {
    final String name = "testRedaction";
    final String fieldName = "testField";
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata(name, fieldName, start, end);

    assertThat(fieldRedactionMetadata.name).isEqualTo(name);
    assertThat(fieldRedactionMetadata.fieldName).isEqualTo(fieldName);
    assertThat(fieldRedactionMetadata.startTimeEpochMs).isEqualTo(start);
    assertThat(fieldRedactionMetadata.endTimeEpochMs).isEqualTo(end);
    assertThat(fieldRedactionMetadata.matchFields).isEmpty();
  }

  @Test
  public void testFieldRedactionMetadataWithMatchFields() {
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();
    Map<String, String> matchFields = new HashMap<>(Map.of("app", "envoy-www"));

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata("testRedaction", "path", start, end, matchFields);
    matchFields.put("other", "value");
    assertThat(fieldRedactionMetadata.matchFields).isEqualTo(Map.of("app", "envoy-www"));

    assertThat(new FieldRedactionMetadata("testRedaction", "path", start, end, null).matchFields)
        .isEmpty();
  }

  @Test
  public void testMatchesFields() {
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    FieldRedactionMetadata noMatchFields =
        new FieldRedactionMetadata("testRedaction", "path", start, end);
    assertThat(noMatchFields.matchesFields(Map.of())).isTrue();
    assertThat(noMatchFields.matchesFields(Map.of("app", "envoy-www"))).isTrue();

    FieldRedactionMetadata withMatchFields =
        new FieldRedactionMetadata(
            "testRedaction", "path", start, end, Map.of("app", "envoy-www", "status", "200"));
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", 200))).isTrue();
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", "200"))).isTrue();
    // every entry must match
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", 500))).isFalse();
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www"))).isFalse();
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-api", "status", 200))).isFalse();
    assertThat(withMatchFields.matchesFields(Map.of())).isFalse();

    // numeric document values compare numerically
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", 200.0d)))
        .isTrue();
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", 200L))).isTrue();
    assertThat(withMatchFields.matchesFields(Map.of("app", "envoy-www", "status", 200.5d)))
        .isFalse();
    FieldRedactionMetadata nonNumericExpected =
        new FieldRedactionMetadata("testRedaction", "path", start, end, Map.of("status", "ok"));
    assertThat(nonNumericExpected.matchesFields(Map.of("status", 200))).isFalse();
    assertThat(nonNumericExpected.matchesFields(Map.of("status", "ok"))).isTrue();
  }

  @Test
  public void testInvalidMatchFields() {
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    assertThatIllegalArgumentException()
        .isThrownBy(
            () -> new FieldRedactionMetadata("testRedaction", "path", start, end, Map.of("", "x")));
    assertThatIllegalArgumentException()
        .isThrownBy(() ->
            new FieldRedactionMetadata("testRedaction", "path", start, end, Map.of("app", " ")));
  }

  @Test
  public void testValidFieldRedactionMetadata() {
    final String name = "testRedaction";
    final String fieldName = "testField";
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    // invalid redaction name
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata("", fieldName, start, end));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata(null, fieldName, start, end));
    // invalid field name
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata(name, "", start, end));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata(name, null, start, end));
    // start time == 0
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata(name, fieldName, 0L, end));
    // start time > end time
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new FieldRedactionMetadata(name, fieldName, end, start));
  }

  @Test
  public void testInRedactionTimerange() {
    final String name = "testRedaction";
    final String fieldName = "testField";
    final Instant time = Instant.now();
    final long start = time.toEpochMilli();
    final long end = time.plusSeconds(10).toEpochMilli();

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata(name, fieldName, start, end);

    assertThat(fieldRedactionMetadata.inRedactionTimerange(start)).isTrue();
    assertThat(fieldRedactionMetadata.inRedactionTimerange(end)).isTrue();
    assertThat(fieldRedactionMetadata.inRedactionTimerange(time.plusSeconds(5).toEpochMilli()))
        .isTrue();
    assertThat(fieldRedactionMetadata.inRedactionTimerange(time.minusSeconds(10).toEpochMilli()))
        .isFalse();
    assertThat(fieldRedactionMetadata.inRedactionTimerange(time.plusSeconds(15).toEpochMilli()))
        .isFalse();
  }
}
