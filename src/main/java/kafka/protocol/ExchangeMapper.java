package kafka.protocol;

import java.io.EOFException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import kafka.message.apiversions.ApiVersionsRequestV4;
import kafka.protocol.io.ByteBufferAccessor;
import kafka.protocol.io.Readable;
import kafka.protocol.io.Writable;
import lombok.SneakyThrows;

public class ExchangeMapper {
  private static final int MAX_MESSAGE_SIZE = 1024 * 1024;
  private final Map<RequestApi, Function<Readable, ? extends RequestBody>> deserializers =
      new HashMap<>();

  public ExchangeMapper() {
    deserializers.put(ApiVersionsRequestV4.API, ApiVersionsRequestV4::deserialize);
  }

  @SneakyThrows
  public Request receiveRequest(InputStream in) {
    byte[] sizeBytes = in.readNBytes(4);
    if (sizeBytes.length < 4) {
      throw new EOFException();
    }

    int messageSize = ByteBuffer.wrap(sizeBytes).getInt();
    if (messageSize < 0 || messageSize > MAX_MESSAGE_SIZE) {
      throw new InvalidFrameException(messageSize);
    }

    byte[] payloadBytes = in.readNBytes(messageSize);
    if (payloadBytes.length < messageSize) {
      throw new EOFException();
    }

    Readable input = new ByteBufferAccessor(ByteBuffer.wrap(payloadBytes));
    RequestHeader requestHeader = RequestHeader.deserialize(input);

    Function<Readable, ? extends RequestBody> deserializer = getDeserializer(requestHeader);
    RequestBody requestBody = deserializer.apply(input);
    return new Request(requestHeader, requestBody);
  }

  @SneakyThrows
  public void sendResponse(OutputStream out, Response response) {
    int messageSize = response.header().size() + response.body().size();
    ByteBuffer buf = ByteBuffer.allocate(4 + messageSize);
    Writable output = new ByteBufferAccessor(buf);

    output.writeInt(messageSize);
    response.serialize(output);

    buf.flip();
    out.write(buf.array(), 0, buf.limit());
  }

  @SneakyThrows
  public void sendErrorResponse(OutputStream out, int correlationId, short errorCode) {
    ByteBuffer buf = ByteBuffer.allocate(10);
    Writable output = new ByteBufferAccessor(buf);
    output.writeInt(4 + 2);
    output.writeInt(correlationId);
    output.writeShort(errorCode);

    out.write(buf.array(), 0, buf.limit());
  }

  private Function<Readable, ? extends RequestBody> getDeserializer(RequestHeader requestHeader)
      throws ProtocolException {
    Function<Readable, ? extends RequestBody> deserializer =
        deserializers.get(requestHeader.requestApi());
    if (deserializer == null) {
      throw new ProtocolException(ErrorCode.UNSUPPORTED_VERSION, requestHeader.correlationId());
    }
    return deserializer;
  }

  public List<RequestApi> requestApis() {
    return new ArrayList<>(deserializers.keySet());
  }
}
