package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("The message types of OTLP")
class OtlpMessagesTest {

    static Stream<Descriptor> messages() {
        return MessageTypes.ALL.keySet().stream();
    }

    @DisplayName("have the fields that the bundled .proto files define")
    @ParameterizedTest
    @MethodSource("messages")
    void sameFields(Descriptor generated) {
        assertThat(MessageTypes.of(generated).fields().stream().map(field -> String.join(" ",
                        String.valueOf(field.number()), field.name(), kind(field), String.valueOf(field.repeated()),
                        String.valueOf(field.tag()))))
                .containsExactlyInAnyOrderElementsOf(generated.getFields().stream().map(field -> String.join(" ",
                        String.valueOf(field.getNumber()), field.getJsonName(), kind(field),
                        String.valueOf(field.isRepeated()), String.valueOf(tag(field)))).toList());
    }

    @DisplayName("know which fields exclude each other")
    @ParameterizedTest
    @MethodSource("messages")
    void sameAlternatives(Descriptor generated) {
        assertThat(generated.getRealOneofs()).hasSizeLessThanOrEqualTo(1);
        assertThat(generated.getFields()).allSatisfy(field ->
                assertThat(MessageTypes.of(generated).isAlternative(field.getNumber()))
                        .isEqualTo(field.getRealContainingOneof() != null));
    }

    private static String kind(MessageType.Field field) {
        return switch (field.kind()) {
            case ID -> "BYTES";
            // Two fields of the same message type have to refer to the same object.
            case MESSAGE -> MessageTypes.ALL.entrySet().stream()
                    .filter(entry -> entry.getValue() == field.message())
                    .map(entry -> entry.getKey().getFullName())
                    .findFirst().orElseThrow();
            default -> field.kind().name();
        };
    }

    private static String kind(FieldDescriptor field) {
        return field.getType() == FieldDescriptor.Type.MESSAGE
                ? field.getMessageType().getFullName()
                : field.getType().name();
    }

    private static int tag(FieldDescriptor field) {
        return field.getNumber() << 3 | (field.isPacked() ? 2 : field.getLiteType().getWireType());
    }
}
