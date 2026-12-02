package kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import kafka.protocol.ExchangeMapper;
import kafka.protocol.Requests;
import org.junit.jupiter.api.Test;

class ClientTest {

  @Test
  void sendsApiVersionsResponse() {
    ExchangeMapper exchangeMapper = new ExchangeMapper();
    ByteArrayInputStream in = new ByteArrayInputStream(Requests.API_VERSIONS_V4.request());
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    Client client = new Client(in, out, exchangeMapper);
    client.exchange();

    assertThat(out.toByteArray()).containsExactly(Requests.API_VERSIONS_V4.response());
  }

  @Test
  void sendsErrorFrameForUnknownApi() {
    ExchangeMapper exchangeMapper = new ExchangeMapper();
    byte[] invalidFrame = Requests.API_VERSIONS_V4.request().clone();
    invalidFrame[4] = 0x00;
    invalidFrame[5] = 0x03;
    ByteArrayInputStream in = new ByteArrayInputStream(invalidFrame);
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    Client client = new Client(in, out, exchangeMapper);
    client.exchange();

    assertThat(out.toByteArray()).containsExactly(Requests.API_VERSIONS_V4.errorResponse());
  }
}
