package kafka.message.apiversions;

import kafka.protocol.RequestApi;
import kafka.protocol.RequestBody;
import kafka.protocol.io.Readable;

public record ApiVersionsRequestV4(ClientSoftware clientSoftware) implements RequestBody {
  public static final RequestApi API = RequestApi.of(18, 4);

  public static ApiVersionsRequestV4 deserialize(Readable input) {
    return new ApiVersionsRequestV4(
        ClientSoftware.of(
            input.readString(input.readUnsignedVarint() - 1),
            input.readString(input.readUnsignedVarint() - 1)));
  }

  public record ClientSoftware(String name, String version) {
    public static ClientSoftware of(String name, String version) {
      return new ClientSoftware(name, version);
    }
  }
}
