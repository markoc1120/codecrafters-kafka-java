package kafka.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.util.Arrays;
import java.util.stream.Stream;
import kafka.message.apiversions.ApiVersionsRequestV4;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ExchangeMapperTest {

  static Stream<Arguments> invalidCases() {
    Requests.ApiVersionsV4Exchange exchange = Requests.API_VERSIONS_V4;
    byte[] request = exchange.request();

    byte[] truncated = Arrays.copyOfRange(request, 0, 10);
    byte[] oversized = request.clone();
    oversized[0] = 0x7f;
    oversized[1] = (byte) 0xff;
    oversized[2] = (byte) 0xff;
    oversized[3] = (byte) 0xff;
    byte[] unknown = request.clone();
    unknown[4] = (byte) 0x00;
    unknown[5] = (byte) 0xff;

    return Stream.of(
        Arguments.of("truncated frame", truncated, EOFException.class),
        Arguments.of("oversized frame", oversized, InvalidFrameException.class),
        Arguments.of("unknown API", unknown, ProtocolException.class));
  }

  @Test
  void receivesValidRequest() {
    ExchangeMapper exchangeMapper = new ExchangeMapper();
    Requests.ApiVersionsV4Exchange exchange = Requests.API_VERSIONS_V4;
    ByteArrayInputStream input = new ByteArrayInputStream(exchange.request());
    Request parsedRequest = exchangeMapper.receiveRequest(input);

    assertThat(parsedRequest)
        .isEqualTo(
            new Request(
                new RequestHeader(
                    exchange.requestApi(), exchange.correlationId(), exchange.clientId()),
                new ApiVersionsRequestV4(
                    new ApiVersionsRequestV4.ClientSoftware(
                        exchange.softwareName(), exchange.softwareVersion()))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidCases")
  void receivesInvalidRequest(String name, byte[] frame, Class<? extends Throwable> expected) {
    ExchangeMapper exchangeMapper = new ExchangeMapper();
    assertThatThrownBy(() -> exchangeMapper.receiveRequest(new ByteArrayInputStream(frame)))
        .isInstanceOf(expected);
  }
}
