package kafka.protocol;

public record RequestApi(short requestApiKey, short requestApiVersion) {
  public static RequestApi of(short requestApiKey, short requestApiVersion) {
    return new RequestApi(requestApiKey, requestApiVersion);
  }

  public static RequestApi of(int requestApiKey, int requestApiVersion) {
    return new RequestApi((short) requestApiKey, (short) requestApiVersion);
  }
}
