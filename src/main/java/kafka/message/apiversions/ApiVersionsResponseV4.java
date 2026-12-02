package kafka.message.apiversions;

import java.util.List;
import kafka.protocol.ErrorCode;
import kafka.protocol.ResponseBody;
import kafka.protocol.io.Writable;

public record ApiVersionsResponseV4(List<ApiVersionsResponseV4.Key> apiKeys, int throttleTime)
    implements ResponseBody {

  @Override
  public void serialize(Writable output) {
    output.writeShort(ErrorCode.NONE.value());
    output.writeUnsignedVarint(apiKeys.size() + 1);
    apiKeys.forEach(key -> key.serialize(output));
    output.writeInt(throttleTime);

    output.writeUnsignedVarint(0); // tag buffer
  }

  @Override
  public int size() {
    return 2 + 1 + apiKeys.stream().mapToInt(Key::size).sum() + 4 + 1;
  }

  public record Key(short apiKey, short minVersion, short maxVersion) {
    public void serialize(Writable output) {
      output.writeShort(apiKey);
      output.writeShort(minVersion);
      output.writeShort(maxVersion);

      output.writeUnsignedVarint(0); // tag buffer
    }

    public int size() {
      return 3 * Short.BYTES + 1;
    }
  }
}
