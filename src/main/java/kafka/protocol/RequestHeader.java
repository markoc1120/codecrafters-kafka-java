package kafka.protocol;

import kafka.protocol.io.Readable;
import kafka.protocol.io.Writable;

public record RequestHeader(RequestApi requestApi, int correlationId, String clientId) {

  public static RequestHeader deserialize(Readable payload) {
    RequestApi requestApi = RequestApi.of(payload.readShort(), payload.readShort());
    int correlationId = payload.readInt();
    String clientId = payload.readString(payload.readShort());
    payload.readByte(); // Tag buffer
    return new RequestHeader(requestApi, correlationId, clientId);
  }

  public void serialize(Writable output) {
    output.writeInt(correlationId);
  }

  public int size() {
    return Integer.BYTES;
  }
}
