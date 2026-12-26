package dev.nthings.otlp4j.codec;

/// Checks that a protobuf parser would accept a message, without building anything.
///
/// A received request is passed on as it arrived, so what the next receiver would refuse has to be refused here, where
/// the sender that is to blame still waits for an answer.
final class WireValidator {

    /// Whether a message was found that occurs more than once where there is only one.
    private boolean inParts;

    private WireValidator() {}

    /// Checks a message.
    ///
    /// @return `message`, or what it amounts to when it contains messages in parts, as [MessageParts] explains. So a
    ///         reader of the result does not have to deal with those.
    /// @throws MalformedMessageException when `message` is not one of this type
    static WireBytes check(WireBytes message, MessageType type) {
        var validator = new WireValidator();
        validator.check(new WireReader(message), type);
        return validator.inParts ? MessageParts.join(message, type) : message;
    }

    private void check(WireReader in, MessageType type) {
        // One bit per field number. No message of OTLP has a number that is too large for that.
        var messages = 0L;
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            var field = type.field(WireType.number(tag));
            var wireType = WireType.of(tag);
            if (field == null) {
                in.skip(tag);
            } else if (wireType != field.kind().wireType) {
                if (wireType == WireType.LENGTH_DELIMITED && field.isPacked()) {
                    in.checkPacked(field.kind().wireType);
                } else {
                    // Not the field it seems to be, which is no error.
                    in.skip(tag);
                }
            } else {
                switch (field.kind()) {
                    case MESSAGE -> {
                        if (!field.repeated()) {
                            var bit = 1L << field.number();
                            inParts |= (messages & bit) != 0;
                            messages |= bit;
                        }
                        var outer = in.enter();
                        check(in, field.message());
                        in.leave(outer);
                    }
                    case STRING -> in.checkString();
                    default -> in.skip(tag);
                }
            }
        }
    }
}
