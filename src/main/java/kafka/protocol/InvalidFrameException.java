package kafka.protocol;

public class InvalidFrameException extends RuntimeException {
  public InvalidFrameException(int messageSize) {
    super("invalid frame size: " + messageSize);
  }
}
