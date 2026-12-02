package kafka;

import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import kafka.message.apiversions.ApiVersionsRequestV4;
import kafka.message.apiversions.ApiVersionsResponseV4;
import kafka.protocol.ErrorCode;
import kafka.protocol.ExchangeMapper;
import kafka.protocol.ProtocolException;
import kafka.protocol.Request;
import kafka.protocol.Response;

public class Client implements Runnable {
  private final InputStream in;
  private final OutputStream out;
  private final ExchangeMapper exchangeMapper;

  public Client(InputStream in, OutputStream out, ExchangeMapper exchangeMapper) {
    this.in = in;
    this.out = out;
    this.exchangeMapper = exchangeMapper;
  }

  @Override
  public void run() {
    while (true) {
      exchange();
    }
  }

  public void exchange() {
    try {
      Request request = exchangeMapper.receiveRequest(in);
      Response response = handle(request);
      exchangeMapper.sendResponse(out, response);
    } catch (ProtocolException e) {
      exchangeMapper.sendErrorResponse(out, e.correlationId(), e.code().value());
    }
  }

  private Response handle(Request request) {
    return switch (request.body()) {
      case ApiVersionsRequestV4 apiVersionsRequestV4 ->
          new Response(request.requestHeader(), handleApiVersionsRequest());
      default ->
          throw new ProtocolException(
              ErrorCode.UNKNOWN_SERVER_ERROR, request.requestHeader().correlationId());
    };
  }

  private ApiVersionsResponseV4 handleApiVersionsRequest() {
    List<ApiVersionsResponseV4.Key> apiKeys =
        exchangeMapper.requestApis().stream()
            .map(requestApi ->
                new ApiVersionsResponseV4.Key(
                    requestApi.requestApiKey(), (short) 0, requestApi.requestApiVersion()))
            .toList();

    return new ApiVersionsResponseV4(apiKeys, 0);
  }
}
