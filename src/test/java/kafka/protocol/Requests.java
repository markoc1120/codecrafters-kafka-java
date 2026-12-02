package kafka.protocol;

import java.util.HexFormat;

public final class Requests {

  public static final ApiVersionsV4Exchange API_VERSIONS_V4 =
      new ApiVersionsV4Exchange(
          HexFormat.of()
              .parseHex(
                  "00000023" // message_size: 35
                      + "0012" // request_api_key: 18
                      + "0004" // request_api_version: 4
                      + "67890abc" // correlation_id
                      + "0009" // client_id length (int16)
                      + "6b61666b612d636c69" // "kafka-cli"
                      + "00" // header tag buffer
                      + "0a" // client_software_name, compact: 9 + 1
                      + "6b61666b612d636c69" // "kafka-cli"
                      + "04" // client_software_version, compact: 3 + 1
                      + "302e31" // "0.1"
                      + "00"), // body tag buffer
          HexFormat.of()
              .parseHex(
                  "00000013" // message_size: 19
                      + "67890abc" // correlation_id
                      + "0000" // error_code: NONE
                      + "02" // api_keys array: 1 entry
                      + "0012" // api_key: 18
                      + "0000" // min_version: 0
                      + "0004" // max_version: 4
                      + "00" // entry tag buffer
                      + "00000000" // throttle_time_ms: 0
                      + "00"), // body tag buffer
          0x67890abc,
          "kafka-cli",
          "kafka-cli",
          "0.1",
          RequestApi.of(18, 4),
          HexFormat.of().parseHex("00000006" + "67890abc" + "0023"));

  private Requests() {}

  public record ApiVersionsV4Exchange(
      byte[] request,
      byte[] response,
      int correlationId,
      String clientId,
      String softwareName,
      String softwareVersion,
      RequestApi requestApi,
      byte[] errorResponse) {}
}
