package com.slack.astra.metadata.redaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.google.protobuf.InvalidProtocolBufferException;
import com.slack.astra.metadata.fieldredaction.FieldRedactionMetadata;
import com.slack.astra.metadata.fieldredaction.FieldRedactionMetadataSerializer;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class FieldRedactionMetadataSerializerTest {
  private final FieldRedactionMetadataSerializer serializer =
      new FieldRedactionMetadataSerializer();

  @Test
  public void testCacheNodeAssignmentSerializer() throws InvalidProtocolBufferException {
    final String name = "testRedaction";
    final String fieldName = "testField";
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata(name, fieldName, start, end);

    String serializedFieldRedactionMetadata = serializer.toJsonStr(fieldRedactionMetadata);
    assertThat(serializedFieldRedactionMetadata).isNotEmpty();

    FieldRedactionMetadata deserializedFieldRedactionMetadata =
        serializer.fromJsonStr(serializedFieldRedactionMetadata);
    assertThat(deserializedFieldRedactionMetadata).isEqualTo(fieldRedactionMetadata);

    assertThat(deserializedFieldRedactionMetadata.name).isEqualTo(name);
    assertThat(deserializedFieldRedactionMetadata.fieldName).isEqualTo(fieldName);
    assertThat(deserializedFieldRedactionMetadata.startTimeEpochMs).isEqualTo(start);
    assertThat(deserializedFieldRedactionMetadata.endTimeEpochMs).isEqualTo(end);
    assertThat(deserializedFieldRedactionMetadata.matchFields).isEmpty();
  }

  @Test
  public void testSerializerWithMatchFields() throws InvalidProtocolBufferException {
    final long start = Instant.now().toEpochMilli();
    final long end = Instant.now().plusSeconds(10).toEpochMilli();
    final Map<String, String> matchFields = Map.of("app", "envoy-www", "region", "us-east-1");

    FieldRedactionMetadata fieldRedactionMetadata =
        new FieldRedactionMetadata("testRedaction", "path", start, end, matchFields);

    FieldRedactionMetadata deserializedFieldRedactionMetadata =
        serializer.fromJsonStr(serializer.toJsonStr(fieldRedactionMetadata));
    assertThat(deserializedFieldRedactionMetadata.matchFields).isEqualTo(matchFields);
  }

  @Test
  public void testDeserializeWithoutMatchFields() throws InvalidProtocolBufferException {
    // records written before matchFields existed have no match_fields key
    FieldRedactionMetadata deserializedFieldRedactionMetadata =
        serializer.fromJsonStr(
            "{\"name\":\"testRedaction\",\"fieldName\":\"path\","
                + "\"startTimeEpochMs\":\"1000\",\"endTimeEpochMs\":\"2000\"}");
    assertThat(deserializedFieldRedactionMetadata.fieldName).isEqualTo("path");
    assertThat(deserializedFieldRedactionMetadata.matchFields).isEmpty();
  }

  @Test
  public void testInvalidSerializations() {
    Throwable serializeNull = catchThrowable(() -> serializer.toJsonStr(null));
    assertThat(serializeNull).isInstanceOf(IllegalArgumentException.class);

    Throwable deserializeNull = catchThrowable(() -> serializer.fromJsonStr(null));
    assertThat(deserializeNull).isInstanceOf(InvalidProtocolBufferException.class);

    Throwable deserializeEmpty = catchThrowable(() -> serializer.fromJsonStr(""));
    assertThat(deserializeEmpty).isInstanceOf(InvalidProtocolBufferException.class);

    Throwable deserializeCorrupt = catchThrowable(() -> serializer.fromJsonStr("test"));
    assertThat(deserializeCorrupt).isInstanceOf(InvalidProtocolBufferException.class);
  }
}
