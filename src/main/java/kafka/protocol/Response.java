package kafka.protocol;

import kafka.protocol.io.Writable;

public record Response(RequestHeader header, ResponseBody body) {
  public void serialize(Writable output) {
    header.serialize(output);
    body.serialize(output);
  }
}
