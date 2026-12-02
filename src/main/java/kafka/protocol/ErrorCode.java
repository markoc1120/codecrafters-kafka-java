package kafka.protocol;

import lombok.Getter;
import lombok.experimental.Accessors;

@Getter
@Accessors(fluent = true)
public enum ErrorCode {
  UNKNOWN_SERVER_ERROR(-1),
  NONE(0),
  UNSUPPORTED_VERSION(35);

  private final short value;

  ErrorCode(int value) {
    this.value = (short) value;
  }
}
